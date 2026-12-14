package era

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tombstoned is stateWith(transfers...) closed by a tombstone at end, as
// did-directory resolves it: soft, or hard when hard is set, in which case
// hardDeletedFrom is the final era's start (nil for the genesis era).
func tombstoned(end time.Time, hard bool, transfers ...time.Time) *control.State {
	st := stateWith(transfers...)
	final := &st.Eras[len(st.Eras)-1]
	final.End = &end
	st.Deactivated = true
	if hard {
		st.HardDeleted = true
		st.HardDeletedFrom = final.Start
	}
	return st
}

// issued sets tok's iat.
func issued(tok *tokenclaims.Token, t time.Time) *tokenclaims.Token {
	tok.IssuedAt = jwt.NewNumericDate(t)
	return tok
}

// withLive adds a live unlock grant on tok's first subject, in its era.
func withLive(tok *tokenclaims.Token) *tokenclaims.Token {
	g := tok.Grants[0]
	tok.Grants = append(tok.Grants, tokenclaims.Grant{
		Subject: g.Subject, Abilities: []string{tokenclaims.AbilityCommandUnlock}, Era: g.Era,
	})
	return tok
}

// liveOnly is a token with a single live unlock grant and no era.
func liveOnly() *tokenclaims.Token {
	tok := tokenFor(nil)
	tok.Grants[0].Abilities = []string{tokenclaims.AbilityCommandUnlock}
	return tok
}

func window(from, to *time.Time) tokenclaims.Window { return tokenclaims.Window{Start: from, End: to} }

func closedEra(mode string) float64 {
	return testutil.ToFloat64(tokenClosedEraTotal.WithLabelValues(mode))
}

func eraMissing() float64 { return testutil.ToFloat64(tokenEraMissingTotal) }

// Times shared by the delete tests: the car was sold at sale (era 0 to era 1)
// and its final era closed by a tombstone at closedAt; now is t0, and a token
// minted after the close carries afterClose.
var (
	sale       = t0.Add(-2 * time.Hour)
	closedAt   = t0.Add(-time.Minute)
	afterClose = t0.Add(-30 * time.Second)
)

func TestHardDeletedRefusesFinalEraTokens(t *testing.T) {
	hard := func() *control.State { return tombstoned(closedAt, true, sale) }
	cases := []struct {
		name  string
		state *control.State
		tok   *tokenclaims.Token
	}{
		{"the deleter's era-1 token", hard(), withLive(tokenFor(era(1), window(at(sale), nil)))},
		{"the seller's history, minted after the sale in the buyer's era", hard(), tokenFor(era(1), window(nil, at(sale)))},
		{"era 1 before the tombstone takes effect", tombstoned(t0.Add(2*time.Minute), true, sale), tokenFor(era(1), window(at(sale), nil))},
		{"era-less after the close, inside the final era", hard(), issued(tokenFor(nil, window(at(sale), at(closedAt))), afterClose)},
		{"era-less after the close, live only", hard(), issued(liveOnly(), afterClose)},
	}
	for _, requireEra := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s, requireEra %t", tc.name, requireEra), func(t *testing.T) {
				now := t0
				c := newChecker(answers(ok(tc.state)), requireEra, &now)
				stale, missing := testutil.ToFloat64(tokenStaleTotal), eraMissing()

				got, err := c.Check(context.Background(), tc.tok)

				require.ErrorIs(t, err, ErrStale)
				assert.Nil(t, got)
				assert.Equal(t, stale+1, testutil.ToFloat64(tokenStaleTotal))
				assert.Equal(t, missing, eraMissing())
			})
		}
	}
}

func TestHardDeletedKeepsPriorEraHistory(t *testing.T) {
	prior := tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(sale))}
	// After the close the host gives the seller's retained history up to the
	// sale with no era. A host that reads hard as soft would give a grant
	// running to the close; dq cuts it at hardDeletedFrom.
	history := func(iat time.Time) *tokenclaims.Token {
		tok := tokenFor(nil, window(at(sale.Add(-time.Hour)), at(sale)))
		tok.Grants = append(tok.Grants, tokenclaims.Grant{
			Subject: car, Abilities: []string{tokenclaims.AbilityLocationPrecise},
			Windows: tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(closedAt))},
		})
		return issued(withLive(tok), iat)
	}
	cases := []struct {
		name  string
		state *control.State
		iat   time.Time
	}{
		{"after the close", tombstoned(closedAt, true, sale), afterClose},
		// The host stops stamping the final era once the car is hard-deleted,
		// so the seller's history arrives with no era before effectiveAt too.
		{"before the tombstone takes effect", tombstoned(t0.Add(2*time.Minute), true, sale), t0.Add(-10 * time.Second)},
		{"minted before the close", tombstoned(closedAt, true, sale), closedAt.Add(-10 * time.Minute)},
	}
	for _, requireEra := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s, requireEra %t", tc.name, requireEra), func(t *testing.T) {
				now := t0
				c := newChecker(answers(ok(tc.state)), requireEra, &now)
				tok := history(tc.iat)
				untouched, err := json.Marshal(tok)
				require.NoError(t, err)
				hardBefore, softBefore, missing := closedEra(control.DeleteModeHard), closedEra(control.DeleteModeSoft), eraMissing()

				got, err := c.Check(context.Background(), tok)

				require.NoError(t, err)
				require.Len(t, got.Grants, 2, "the live unlock is dropped")
				for _, g := range got.Grants {
					assert.NotContains(t, g.Abilities, tokenclaims.AbilityCommandUnlock)
					assert.Equal(t, prior, g.Windows)
				}
				assert.Equal(t, hardBefore+1, closedEra(control.DeleteModeHard))
				assert.Equal(t, softBefore, closedEra(control.DeleteModeSoft))
				assert.Equal(t, missing, eraMissing())
				after, err := json.Marshal(tok)
				require.NoError(t, err)
				assert.JSONEq(t, string(untouched), string(after), "the input token is unchanged")
			})
		}
	}
}

func TestHardDeletedFromGenesisRefusesAll(t *testing.T) {
	state := tombstoned(closedAt, true)
	require.Nil(t, state.HardDeletedFrom, "the genesis era is open at the front")
	cases := []struct {
		name string
		tok  *tokenclaims.Token
	}{
		{"era-less history up to the close", issued(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), at(closedAt))), afterClose)},
		{"era-less history from the unbounded past", issued(tokenFor(nil, window(nil, at(closedAt))), afterClose)},
		{"era 0", tokenFor(era(0), window(at(closedAt.Add(-time.Hour)), nil))},
	}
	for _, requireEra := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s, requireEra %t", tc.name, requireEra), func(t *testing.T) {
				now := t0
				c := newChecker(answers(ok(state)), requireEra, &now)

				got, err := c.Check(context.Background(), tc.tok)

				require.ErrorIs(t, err, ErrStale)
				assert.Nil(t, got)
			})
		}
	}
}

func TestClosedEraHistoryServed(t *testing.T) {
	want := tokenclaims.Windows{window(at(closedAt.Add(-time.Hour)), at(closedAt))}
	for _, requireEra := range []bool{false, true} {
		for _, iat := range []time.Time{afterClose, closedAt} {
			t.Run(fmt.Sprintf("iat %s, requireEra %t", iat.Format(time.TimeOnly), requireEra), func(t *testing.T) {
				now := t0
				c := newChecker(answers(ok(tombstoned(closedAt, false, sale))), requireEra, &now)
				tok := issued(withLive(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), nil))), iat)
				softBefore, hardBefore, missing := closedEra(control.DeleteModeSoft), closedEra(control.DeleteModeHard), eraMissing()

				got, err := c.Check(context.Background(), tok)

				require.NoError(t, err)
				require.Len(t, got.Grants, 1, "the live unlock is dropped")
				assert.Equal(t, []string{tokenclaims.AbilityTelemetryRead}, got.Grants[0].Abilities)
				assert.Equal(t, want, got.Grants[0].Windows)
				assert.Equal(t, softBefore+1, closedEra(control.DeleteModeSoft))
				assert.Equal(t, hardBefore, closedEra(control.DeleteModeHard))
				assert.Equal(t, missing, eraMissing())
			})
		}
	}
	t.Run("nothing before the end is stale", func(t *testing.T) {
		now := t0
		c := newChecker(answers(ok(tombstoned(closedAt, false))), false, &now)

		_, err := c.Check(context.Background(), issued(liveOnly(), afterClose))

		require.ErrorIs(t, err, ErrStale)
	})
}

func TestClosedEraMintedBeforeEnd(t *testing.T) {
	cases := []struct {
		name string
		tok  *tokenclaims.Token
	}{
		{"iat before the end", issued(withLive(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), nil))), closedAt.Add(-time.Second))},
		{"no iat", withLive(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), nil)))},
	}
	for _, tc := range cases {
		t.Run(tc.name+", the legacy path serves it unchecked", func(t *testing.T) {
			now := t0
			r := answers(ok(tombstoned(closedAt, false)))
			c := newChecker(r, false, &now)
			softBefore, missing := closedEra(control.DeleteModeSoft), eraMissing()

			got, err := c.Check(context.Background(), tc.tok)

			require.NoError(t, err)
			assert.Same(t, tc.tok, got)
			assert.Equal(t, 1, r.callCount())
			assert.Equal(t, missing+1, eraMissing())
			assert.Equal(t, softBefore, closedEra(control.DeleteModeSoft))
		})
		t.Run(tc.name+", stale when an era is required", func(t *testing.T) {
			now := t0
			c := newChecker(answers(ok(tombstoned(closedAt, false))), true, &now)

			_, err := c.Check(context.Background(), tc.tok)

			require.ErrorIs(t, err, ErrStale)
		})
	}
	t.Run("an era still in force", func(t *testing.T) {
		now := t0
		c := newChecker(answers(ok(tombstoned(t0.Add(time.Minute), false))), true, &now)

		_, err := c.Check(context.Background(), issued(tokenFor(nil, window(at(sale), nil)), afterClose))

		require.ErrorIs(t, err, ErrStale)
	})
}

// outage is a reader that answers state once, then fails as an unreachable
// directory does.
func outage(state *control.State) *fakeReader {
	return answers(ok(state), fail(errors.New("connection refused")))
}

func TestOutageConfirmedHard(t *testing.T) {
	prior := tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(sale))}
	history := issued(withLive(tokenFor(nil, window(at(sale.Add(-time.Hour)), at(closedAt)))), afterClose)

	for _, requireEra := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireEra %t", requireEra), func(t *testing.T) {
			now := t0
			c := newChecker(outage(tombstoned(closedAt, true, sale)), requireEra, &now)
			_, err := c.Check(context.Background(), history)
			require.NoError(t, err)

			now = t0.Add(time.Minute)
			unavailable := testutil.ToFloat64(controlUnavailableTotal)
			got, err := c.Check(context.Background(), history)

			require.NoError(t, err)
			require.Len(t, got.Grants, 1)
			assert.Equal(t, prior, got.Grants[0].Windows)
			assert.Equal(t, unavailable+1, testutil.ToFloat64(controlUnavailableTotal))

			_, err = c.Check(context.Background(), tokenFor(era(1), window(at(sale), nil)))
			require.ErrorIs(t, err, ErrStale)
			_, err = c.Check(context.Background(), issued(tokenFor(nil, window(at(sale), at(closedAt))), afterClose))
			require.ErrorIs(t, err, ErrStale)
		})
	}
	t.Run("before effectiveAt, the final era stamped", func(t *testing.T) {
		now := t0
		c := newChecker(outage(tombstoned(t0.Add(2*time.Minute), true, sale)), false, &now)
		tok := tokenFor(era(1), window(at(sale), nil))
		_, err := c.Check(context.Background(), tok)
		require.ErrorIs(t, err, ErrStale)

		now = t0.Add(time.Minute)
		_, err = c.Check(context.Background(), tok)

		require.ErrorIs(t, err, ErrStale, "not clipped at the last read, which found era 1 in force")
	})
	t.Run("from genesis", func(t *testing.T) {
		now := t0
		c := newChecker(outage(tombstoned(closedAt, true)), false, &now)
		tok := issued(tokenFor(nil, window(nil, at(closedAt))), afterClose)
		_, err := c.Check(context.Background(), tok)
		require.ErrorIs(t, err, ErrStale)

		now = t0.Add(time.Minute)
		_, err = c.Check(context.Background(), tok)

		require.ErrorIs(t, err, ErrStale)
	})
}

func TestOutageConfirmedSoft(t *testing.T) {
	want := tokenclaims.Windows{window(at(closedAt.Add(-time.Hour)), at(closedAt))}
	after := issued(withLive(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), nil))), afterClose)
	before := issued(withLive(tokenFor(nil, window(at(closedAt.Add(-time.Hour)), nil))), closedAt.Add(-time.Second))

	for _, requireEra := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireEra %t", requireEra), func(t *testing.T) {
			now := t0
			c := newChecker(outage(tombstoned(closedAt, false)), requireEra, &now)
			_, err := c.Check(context.Background(), after)
			require.NoError(t, err)

			now = t0.Add(time.Minute)
			soft := closedEra(control.DeleteModeSoft)
			got, err := c.Check(context.Background(), after)

			require.NoError(t, err)
			require.Len(t, got.Grants, 1)
			assert.Equal(t, want, got.Grants[0].Windows)
			assert.Equal(t, soft+1, closedEra(control.DeleteModeSoft))

			got, err = c.Check(context.Background(), before)
			if requireEra {
				require.ErrorIs(t, err, ErrStale)
			} else {
				require.NoError(t, err)
				assert.Same(t, before, got, "minted before the end: the legacy path")
			}

			_, err = c.Check(context.Background(), tokenFor(era(0), window(at(closedAt.Add(-time.Hour)), nil)))
			require.ErrorIs(t, err, ErrStale)
		})
	}
}

// TestOutageUnconfirmedEraLess: with no read on file, an era-less grant
// cannot be told from a deleted car's, so it is refused with
// control_unavailable, as an era grant is. After a read that found the car
// live, it takes the legacy path.
func TestOutageUnconfirmedEraLess(t *testing.T) {
	tok := issued(tokenFor(nil, window(at(t0.Add(-time.Hour)), nil)), afterClose)

	for _, requireEra := range []bool{false, true} {
		t.Run(fmt.Sprintf("no read, requireEra %t", requireEra), func(t *testing.T) {
			now := t0
			c := newChecker(answers(fail(errors.New("connection refused"))), requireEra, &now)

			_, err := c.Check(context.Background(), tok)

			require.ErrorIs(t, err, ErrUnavailable)
		})
	}
	t.Run("live at the last read, requireEra false", func(t *testing.T) {
		now := t0
		c := newChecker(outage(stateWith()), false, &now)
		_, err := c.Check(context.Background(), tok)
		require.NoError(t, err)

		now = t0.Add(time.Minute)
		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		assert.Same(t, tok, got)
	})
	t.Run("live at the last read, requireEra true", func(t *testing.T) {
		now := t0
		c := newChecker(outage(stateWith()), true, &now)
		_, err := c.Check(context.Background(), tok)
		require.ErrorIs(t, err, ErrStale)

		now = t0.Add(time.Minute)
		_, err = c.Check(context.Background(), tok)

		require.ErrorIs(t, err, ErrStale)
	})
	t.Run("confirmation expired", func(t *testing.T) {
		now := t0
		c := newChecker(outage(tombstoned(closedAt, true, sale)), false, &now)
		history := issued(tokenFor(nil, window(at(sale.Add(-time.Hour)), nil)), afterClose)
		_, err := c.Check(context.Background(), history)
		require.NoError(t, err)

		now = t0.Add(ConfirmedTTL)
		_, err = c.Check(context.Background(), history)

		require.ErrorIs(t, err, ErrUnavailable)
	})
}

// TestEraStampedUnchanged: grants that carry an era are judged as #77 judged
// them, a soft-deleted car's included: no closed-era clipping for them.
func TestEraStampedUnchanged(t *testing.T) {
	cases := []struct {
		name  string
		state *control.State
		tok   *tokenclaims.Token
		stale bool
	}{
		{"era 0, never sold", stateWith(), tokenFor(era(0)), false},
		{"era 0 after the sale", stateWith(sale), tokenFor(era(0)), true},
		{"era 1 after the sale", stateWith(sale), tokenFor(era(1)), false},
		{"era 0, soft-deleted", tombstoned(closedAt, false), issued(tokenFor(era(0), window(at(closedAt.Add(-time.Hour)), nil)), afterClose), true},
		{"era 0, soft delete not yet in effect", tombstoned(t0.Add(time.Minute), false), tokenFor(era(0)), false},
		{"era 0 of a car whose buyer hard-deleted era 1", tombstoned(closedAt, true, sale), tokenFor(era(0), window(nil, at(sale))), true},
	}
	for _, requireEra := range []bool{false, true} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%s, requireEra %t", tc.name, requireEra), func(t *testing.T) {
				now := t0
				c := newChecker(answers(ok(tc.state)), requireEra, &now)
				soft, hard, missing := closedEra(control.DeleteModeSoft), closedEra(control.DeleteModeHard), eraMissing()

				got, err := c.Check(context.Background(), tc.tok)

				if tc.stale {
					require.ErrorIs(t, err, ErrStale)
				} else {
					require.NoError(t, err)
					assert.Same(t, tc.tok, got)
				}
				assert.Equal(t, soft, closedEra(control.DeleteModeSoft))
				assert.Equal(t, hard, closedEra(control.DeleteModeHard))
				assert.Equal(t, missing, eraMissing())
			})
		}
	}
}

// bySubject is a reader that answers each subject from its own state.
type bySubject map[string]*control.State

func (b bySubject) Control(_ context.Context, did string) (*control.State, error) {
	if st, ok := b[did]; ok {
		return st, nil
	}
	return nil, fmt.Errorf("%w: %s", client.ErrNotFound, did)
}

// TestMultiSubjectDeletedCarRefusesToken: one subject left with nothing by a
// delete refuses the token, as one stale era does, though the other car is
// live; one left with something keeps it, and the live car keeps everything.
func TestMultiSubjectDeletedCarRefusesToken(t *testing.T) {
	const other = "did:dimo:other"
	reader := bySubject{car: tombstoned(closedAt, true, sale), other: stateWith()}
	liveCar := func() []tokenclaims.Grant {
		return withLive(tokenForSubject(other, nil, window(at(sale), nil))).Grants
	}
	now := t0

	t.Run("the live car alone is served whole", func(t *testing.T) {
		c := newChecker(reader, false, &now)
		tok := issued(&tokenclaims.Token{Grants: liveCar()}, afterClose)

		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		assert.Same(t, tok, got)
	})
	t.Run("nothing left on the deleted car", func(t *testing.T) {
		c := newChecker(reader, false, &now)
		tok := issued(tokenFor(nil, window(at(sale), at(closedAt))), afterClose)
		tok.Grants = append(tok.Grants, liveCar()...)

		_, err := c.Check(context.Background(), tok)

		require.ErrorIs(t, err, ErrStale)
	})
	t.Run("history left on the deleted car", func(t *testing.T) {
		c := newChecker(reader, false, &now)
		tok := issued(tokenFor(nil, window(at(sale.Add(-time.Hour)), at(closedAt))), afterClose)
		tok.Grants = append(tok.Grants, liveCar()...)

		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		require.Len(t, got.Grants, 3)
		assert.Equal(t, tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(sale))}, got.Grants[0].Windows)
		assert.Equal(t, liveCar(), got.Grants[1:], "the live car's grants, its unlock included, are untouched")
	})
}

func TestGoneEraLessIsStale(t *testing.T) {
	for _, requireEra := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireEra %t", requireEra), func(t *testing.T) {
			now := t0
			c := newChecker(answers(fail(fmt.Errorf("%w: x", client.ErrGone))), requireEra, &now)
			unavailable := testutil.ToFloat64(controlUnavailableTotal)

			_, err := c.Check(context.Background(), issued(tokenFor(nil, window(at(sale), nil)), afterClose))

			require.ErrorIs(t, err, ErrStale)
			assert.Equal(t, unavailable, testutil.ToFloat64(controlUnavailableTotal))
		})
	}
}

// TestNotFoundCached: a 404 is reused for CacheTTL like any read.
func TestNotFoundCached(t *testing.T) {
	notFound := fail(fmt.Errorf("%w: x", client.ErrNotFound))
	t.Run("without an era", func(t *testing.T) {
		now := t0
		r := answers(notFound)
		c := newChecker(r, false, &now)
		tok := tokenFor(nil)

		for range 3 {
			got, err := c.Check(context.Background(), tok)
			require.NoError(t, err)
			assert.Same(t, tok, got)
		}
		assert.Equal(t, 1, r.callCount())

		now = t0.Add(CacheTTL)
		_, err := c.Check(context.Background(), tok)
		require.NoError(t, err)
		assert.Equal(t, 2, r.callCount())
	})
	t.Run("with an era", func(t *testing.T) {
		now := t0
		r := answers(notFound)
		c := newChecker(r, false, &now)

		for range 3 {
			_, err := c.Check(context.Background(), tokenFor(era(0)))
			require.ErrorIs(t, err, ErrStale)
			require.ErrorIs(t, err, client.ErrNotFound)
		}
		assert.Equal(t, 3, r.callCount(), "a cached 404 is read again for a grant with an era: the DID may have appeared")
	})
}

// TestNotFoundThenOutage: a 404 is recorded, so an outage after it decides
// the DID as not held: rule 4 for a grant without an era, stale for one with
// an era, and never control_unavailable.
func TestNotFoundThenOutage(t *testing.T) {
	for _, requireEra := range []bool{false, true} {
		t.Run(fmt.Sprintf("requireEra %t", requireEra), func(t *testing.T) {
			now := t0
			c := newChecker(answers(fail(fmt.Errorf("%w: x", client.ErrNotFound)), fail(errors.New("connection refused"))), requireEra, &now)
			tok := tokenFor(nil)
			_, err := c.Check(context.Background(), tok)
			if requireEra {
				require.ErrorIs(t, err, ErrStale)
			} else {
				require.NoError(t, err)
			}

			now = t0.Add(time.Minute)
			got, err := c.Check(context.Background(), tok)

			if requireEra {
				require.ErrorIs(t, err, ErrStale)
			} else {
				require.NoError(t, err)
				assert.Same(t, tok, got)
			}
			_, err = c.Check(context.Background(), tokenFor(era(0)))
			require.ErrorIs(t, err, ErrStale)
		})
	}
}

// TestOutageRememberedSoftDecidesOnItsState: the last read found a soft
// tombstone not yet in effect. A tombstone is final, so during an outage the
// grant's era is judged against that state at now, as a fresh read would
// judge it, rather than clipped at the last read.
func TestOutageRememberedSoftDecidesOnItsState(t *testing.T) {
	end := t0.Add(2 * time.Minute)
	now := t0
	c := newChecker(outage(tombstoned(end, false)), false, &now)
	tok := withLive(tokenFor(era(0), window(at(t0.Add(-time.Hour)), nil)))
	got, err := c.Check(context.Background(), tok)
	require.NoError(t, err)
	require.Same(t, tok, got)

	now = t0.Add(time.Minute)
	got, err = c.Check(context.Background(), tok)
	require.NoError(t, err, "era 0 is still in force: served as a fresh read would serve it")
	assert.Same(t, tok, got)

	now = t0.Add(8 * time.Minute)
	got, err = c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrStale, "the tombstone took effect at its end; no era is in force")
	assert.Nil(t, got)
}

// controlStateVectors loads did-directory's testdata/vectors/control-state.json
// from the module dq builds against.
func controlStateVectors(t *testing.T) map[string]*control.State {
	t.Helper()
	dir, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/DIMO-Network/did-directory").Output()
	require.NoError(t, err, "locate the did-directory module")
	b, err := os.ReadFile(filepath.Join(strings.TrimSpace(string(dir)), "testdata", "vectors", "control-state.json"))
	require.NoError(t, err)
	var f struct {
		Cases []struct {
			Name  string        `json:"name"`
			State control.State `json:"state"`
		} `json:"cases"`
	}
	require.NoError(t, json.Unmarshal(b, &f))
	out := map[string]*control.State{}
	for _, c := range f.Cases {
		out[c.Name] = &c.State
	}
	return out
}

// TestDeleteRulesOnVectors runs the rules over did-directory's control-state
// vectors, so dq reads hardDeleted and hardDeletedFrom as the directory
// writes them: an absent hardDeletedFrom with hardDeleted is hard from
// genesis.
func TestDeleteRulesOnVectors(t *testing.T) {
	vectors := controlStateVectors(t)
	day := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		require.NoError(t, err)
		return v
	}
	end := day("2026-12-08T12:00:00Z")
	transfer := day("2026-06-01T00:00:00Z")
	rotation := day("2026-09-02T00:00:00Z")
	history := issued(withLive(tokenFor(nil, window(at(day("2026-05-01T00:00:00Z")), nil))), end.Add(30*time.Second))
	cases := []struct {
		vector  string
		tok     *tokenclaims.Token
		windows tokenclaims.Windows // nil: stale
	}{
		{"genesis-soft", history, tokenclaims.Windows{window(at(day("2026-05-01T00:00:00Z")), at(end))}},
		{"genesis-soft", tokenFor(era(0)), nil},
		{"genesis-hard", history, nil},
		{"genesis-hard", tokenFor(era(0)), nil},
		{"genesis-transfer-hard", history, tokenclaims.Windows{window(at(day("2026-05-01T00:00:00Z")), at(transfer))}},
		{"genesis-transfer-hard", tokenFor(era(1)), nil},
		{"genesis-transfer-hard", tokenFor(era(0)), nil},
		// A revoke-since rotation started era 1 under the same controller;
		// the hard delete cuts at the rotation, and era 0 survives.
		{"genesis-revokesince-hard", history, tokenclaims.Windows{window(at(day("2026-05-01T00:00:00Z")), at(rotation))}},
		{"genesis-revokesince-hard", tokenFor(era(1)), nil},
		{"genesis-revokesince-hard", tokenFor(era(0)), nil},
	}
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%d %s", i, tc.vector), func(t *testing.T) {
			state, found := vectors[tc.vector]
			require.True(t, found, "vector %s", tc.vector)
			now := end.Add(time.Minute)
			c := newChecker(answers(ok(state)), true, &now)

			got, err := c.Check(context.Background(), tc.tok)

			if tc.windows == nil {
				require.ErrorIs(t, err, ErrStale)
				return
			}
			require.NoError(t, err)
			require.Len(t, got.Grants, 1)
			assert.Equal(t, tc.windows, got.Grants[0].Windows)
		})
	}
	assert.Nil(t, vectors["genesis-hard"].HardDeletedFrom)
	assert.True(t, vectors["genesis-hard"].HardDeleted)
}

// TestTombstoneIsFinal: a read that found the car hard-deleted, then a later
// read of a live car (a lagging mirror, a restored store), then an outage.
// The tombstone still decides.
func TestTombstoneIsFinal(t *testing.T) {
	now := t0
	r := answers(
		ok(tombstoned(closedAt, true, sale)),
		ok(stateWith(sale)),
		fail(errors.New("connection refused")),
	)
	c := newChecker(r, false, &now)
	legacy := issued(withLive(tokenFor(nil, window(at(sale.Add(-time.Hour)), nil))), sale.Add(-time.Hour))
	_, err := c.Check(context.Background(), legacy)
	require.NoError(t, err)

	now = t0.Add(CacheTTL)
	_, err = c.Check(context.Background(), legacy)
	require.NoError(t, err, "the live read is served as read")
	require.Equal(t, 2, r.callCount())

	now = t0.Add(time.Hour)
	got, err := c.Check(context.Background(), legacy)
	require.NoError(t, err)
	assert.NotSame(t, legacy, got, "not served whole")
	require.Len(t, got.Grants, 1)
	assert.Equal(t, tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(sale))}, got.Grants[0].Windows)

	_, err = c.Check(context.Background(), tokenFor(era(1), window(at(sale), nil)))
	require.ErrorIs(t, err, ErrStale, "the final era is refused")
}

// TestTombstoneIsFinalInCache: a live read does not replace a cached
// tombstone either, whatever its time.
func TestTombstoneIsFinalInCache(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(tombstoned(closedAt, true, sale)), ok(stateWith(sale))), false, &now)
	_, err := c.Check(context.Background(), tokenFor(era(0)))
	require.ErrorIs(t, err, ErrStale)

	// A bypass read finishing later finds the car live.
	now = t0.Add(time.Second)
	_, err = c.fetch(context.Background(), car)
	require.NoError(t, err)

	r, ok := c.cached(car, now)
	require.True(t, ok)
	assert.True(t, r.state.Deactivated)
}

// TestConfirmEqualTimeKeepsLaterEra: two checks sharing one reading may
// compute the era in force on either side of a transfer's effectiveAt, and
// whichever confirms last must not move the record back.
func TestConfirmEqualTimeKeepsLaterEra(t *testing.T) {
	st := stateWith(t0)
	r := reading{state: st, fetchedAt: t0}
	e := func(n uint64) *control.Era { return &control.Era{Number: n} }

	for name, tc := range map[string]struct {
		first, second *control.Era
		want          confirmation
	}{
		"later era first":   {e(1), e(0), confirmation{era: 1, at: t0}},
		"earlier era first": {e(0), e(1), confirmation{era: 1, at: t0}},
		"none first":        {nil, e(1), confirmation{none: true, at: t0}},
		"none second":       {e(1), nil, confirmation{none: true, at: t0}},
	} {
		t.Run(name, func(t *testing.T) {
			now := t0
			c := newChecker(answers(ok(st)), false, &now)
			c.confirm(car, r, tc.first, t0)
			c.confirm(car, r, tc.second, t0)
			assert.Equal(t, tc.want, c.confirmed[car])
		})
	}
}

// TestEralessRereadsWhenIssuedAfterReading: under REQUIRE_GRANT_ERA, an
// era-less token issued after a cached reading may be the host's answer for a
// car deleted since, so the checker reads once past the cache before judging
// it, as for an era grant ahead of the reading.
func TestEralessRereadsWhenIssuedAfterReading(t *testing.T) {
	deleted := tombstoned(t0.Add(time.Second), true, sale)
	prior := tokenclaims.Windows{window(at(sale.Add(-time.Hour)), at(sale))}

	t.Run("requireEra true", func(t *testing.T) {
		now := t0
		r := answers(ok(stateWith(sale)), ok(deleted))
		c := newChecker(r, true, &now)
		_, err := c.Check(context.Background(), tokenFor(era(1)))
		require.NoError(t, err)

		now = t0.Add(time.Second)
		tok := issued(withLive(tokenFor(nil, window(at(sale.Add(-time.Hour)), nil))), now)
		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err, "served per rule 1, not token_stale")
		require.Len(t, got.Grants, 1)
		assert.Equal(t, prior, got.Grants[0].Windows)
		assert.Equal(t, 2, r.callCount())
	})
	t.Run("requireEra false reads once", func(t *testing.T) {
		now := t0
		r := answers(ok(stateWith(sale)), ok(deleted))
		c := newChecker(r, false, &now)
		_, err := c.Check(context.Background(), tokenFor(era(1)))
		require.NoError(t, err)

		now = t0.Add(time.Second)
		tok := issued(tokenFor(nil), now)
		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		assert.Same(t, tok, got)
		assert.Equal(t, 1, r.callCount())
	})
	t.Run("issued before the reading", func(t *testing.T) {
		now := t0
		r := answers(ok(stateWith(sale)), ok(deleted))
		c := newChecker(r, true, &now)
		_, err := c.Check(context.Background(), tokenFor(era(1)))
		require.NoError(t, err)

		now = t0.Add(time.Second)
		_, err = c.Check(context.Background(), issued(tokenFor(nil), t0.Add(-time.Second)))

		require.ErrorIs(t, err, ErrStale)
		assert.Equal(t, 1, r.callCount())
	})
}

// TestOutageEralessNewerThanLastRead: under REQUIRE_GRANT_ERA, a token issued
// after the last read of a live car may be the host's answer for a car
// deleted since, which dq cannot know: control_unavailable, not token_stale.
func TestOutageEralessNewerThanLastRead(t *testing.T) {
	now := t0
	c := newChecker(outage(stateWith()), true, &now)
	_, err := c.Check(context.Background(), tokenFor(era(0)))
	require.NoError(t, err)

	now = t0.Add(time.Minute)
	_, err = c.Check(context.Background(), issued(tokenFor(nil), now.Add(-time.Second)))
	require.ErrorIs(t, err, ErrUnavailable)

	_, err = c.Check(context.Background(), issued(tokenFor(nil), t0.Add(-time.Minute)))
	require.ErrorIs(t, err, ErrStale, "issued before the read: nothing deleted since could explain it")
}

// TestNotFoundRereadForEraGrant: a cached 404 is read again past the cache for
// a grant that carries an era, as a DID can appear within CacheTTL.
func TestNotFoundRereadForEraGrant(t *testing.T) {
	now := t0
	r := answers(fail(fmt.Errorf("%w: x", client.ErrNotFound)), ok(stateWith()))
	c := newChecker(r, false, &now)
	_, err := c.Check(context.Background(), tokenFor(nil))
	require.NoError(t, err)

	now = t0.Add(3 * time.Second)
	tok := tokenFor(era(0))
	got, err := c.Check(context.Background(), tok)

	require.NoError(t, err)
	assert.Same(t, tok, got)
	assert.Equal(t, 2, r.callCount())
}

// An erasable chain: the car was sold twice, the first sale protected and the
// second erasable, so the hard delete walks back across the second sale to
// era 1, stops at the era the protected sale opened, and covers eras 1 and 2,
// never era 0.
func TestEra_ErasableChainRefusesSellerEraGrant(t *testing.T) {
	first, second := sale.Add(-time.Hour), sale
	st := tombstoned(closedAt, true, first, second)
	// A protected transfer opened era 1 and an erasable one (a revoke_since
	// would do the same) opened era 2, so the walk stops at era 1:
	// hardDeletedFrom is era 1's start.
	st.HardDeletedFrom = &first

	require.Error(t, refuseHardDeletedEra(car, st, 1))
	require.Error(t, refuseHardDeletedEra(car, st, 2))
	require.NoError(t, refuseHardDeletedEra(car, st, 0), "the era before hardDeletedFrom stays readable")

	// Whole-history hard delete: every era is refused, the seller's included.
	whole := tombstoned(closedAt, true, first, second)
	whole.HardDeletedFrom = nil
	for n := uint64(0); n <= 2; n++ {
		err := refuseHardDeletedEra(car, whole, n)
		require.ErrorIs(t, err, ErrStale, "era %d", n)
	}
	// And through judgeEra, even when the caller holds the seller's era in force.
	err := judgeEra(car, whole, &whole.Eras[0], 0)
	require.ErrorIs(t, err, ErrStale)
}

func TestEraHardDeleted(t *testing.T) {
	from := sale
	st := &control.State{HardDeleted: true, HardDeletedFrom: &from, Eras: []control.Era{
		{Number: 0}, {Number: 1, Start: &from}, {Number: 2, Start: at(sale.Add(time.Hour))},
	}}
	assert.False(t, eraHardDeleted(st, 0), "genesis era is open at the front")
	assert.True(t, eraHardDeleted(st, 1))
	assert.True(t, eraHardDeleted(st, 2))
	assert.True(t, eraHardDeleted(st, 9), "an era the state does not hold fails safe: refused")
	st.HardDeletedFrom = nil
	assert.True(t, eraHardDeleted(st, 0))
	assert.True(t, eraHardDeleted(st, 9), "unknown era, whole history")
	st.HardDeleted = false
	assert.False(t, eraHardDeleted(st, 0))
	assert.False(t, eraHardDeleted(st, 9), "not hard-deleted: nothing is refused")
	assert.False(t, eraHardDeleted(nil, 0))
}
