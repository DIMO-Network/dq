package era

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const car = "did:dimo:car"

var t0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

type answer struct {
	state *control.State
	err   error
}

// fakeReader answers Control from a script, repeating the last answer once
// the script runs out. When block is set, each call waits for it to close.
type fakeReader struct {
	mu      sync.Mutex
	answers []answer
	calls   int
	block   chan struct{}
	entered chan struct{}
}

func (f *fakeReader) Control(ctx context.Context, _ string) (*control.State, error) {
	f.mu.Lock()
	f.calls++
	a := f.answers[min(f.calls, len(f.answers))-1]
	block, entered := f.block, f.entered
	f.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return a.state, a.err
}

func (f *fakeReader) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func answers(as ...answer) *fakeReader { return &fakeReader{answers: as} }

func ok(s *control.State) answer { return answer{state: s} }

func fail(err error) answer { return answer{err: err} }

// stateWith is a controlled car's history: era 0 from the unbounded past, and
// each transfer ending one era and starting the next.
func stateWith(transfers ...time.Time) *control.State {
	st := &control.State{DID: car}
	var start *time.Time
	for i, at := range transfers {
		end := at
		st.Eras = append(st.Eras, control.Era{Number: uint64(i), Start: start, End: &end})
		next := at
		start = &next
	}
	st.Eras = append(st.Eras, control.Era{Number: uint64(len(transfers)), Start: start})
	return st
}

func era(n uint64) *uint64 { return &n }

func at(t time.Time) *time.Time { return &t }

func tokenFor(e *uint64, windows ...tokenclaims.Window) *tokenclaims.Token {
	return tokenForSubject(car, e, windows...)
}

func tokenForSubject(subject string, e *uint64, windows ...tokenclaims.Window) *tokenclaims.Token {
	return &tokenclaims.Token{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "did:dimo:developer"},
		Confirmation:     &tokenclaims.Confirmation{JKT: "thumbprint"},
		Grants: []tokenclaims.Grant{{
			Subject:   subject,
			Abilities: []string{tokenclaims.AbilityTelemetryRead},
			Windows:   windows,
			Era:       e,
		}},
	}
}

// newChecker returns a checker whose clock reads *now.
func newChecker(r ControlReader, requireEra bool, now *time.Time) *Checker {
	log := zerolog.Nop()
	c := NewChecker(r, requireEra, &log)
	c.now = func() time.Time { return *now }
	return c
}

func TestEraZeroCurrentPasses(t *testing.T) {
	now := t0
	r := answers(ok(stateWith()))
	c := newChecker(r, false, &now)
	tok := tokenFor(era(0))

	got, err := c.Check(context.Background(), tok)

	require.NoError(t, err)
	assert.Same(t, tok, got)
	assert.Equal(t, 1, r.callCount())
}

func TestEraBehindIsStale(t *testing.T) {
	now := t0.Add(time.Minute)
	c := newChecker(answers(ok(stateWith(t0))), false, &now)
	before := testutil.ToFloat64(tokenStaleTotal)

	_, err := c.Check(context.Background(), tokenFor(era(0)))

	require.ErrorIs(t, err, ErrStale)
	assert.Equal(t, before+1, testutil.ToFloat64(tokenStaleTotal))
}

func TestTransferNotYetInEffect(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith(now.Add(3*time.Minute)))), false, &now)

	_, err := c.Check(context.Background(), tokenFor(era(0)))

	require.NoError(t, err)
}

func TestDeactivatedIsStale(t *testing.T) {
	deactivated := func(end time.Time) *control.State {
		return &control.State{DID: car, Deactivated: true, Eras: []control.Era{{Number: 0, End: &end}}}
	}
	now := t0

	t.Run("final era ended", func(t *testing.T) {
		c := newChecker(answers(ok(deactivated(now.Add(-time.Minute)))), false, &now)
		_, err := c.Check(context.Background(), tokenFor(era(0)))
		require.ErrorIs(t, err, ErrStale)
	})
	t.Run("final era not yet ended", func(t *testing.T) {
		c := newChecker(answers(ok(deactivated(now.Add(time.Minute)))), false, &now)
		_, err := c.Check(context.Background(), tokenFor(era(0)))
		require.NoError(t, err)
	})
}

func TestAheadOfCacheRereadsOnce(t *testing.T) {
	now := t0
	r := answers(ok(stateWith()), ok(stateWith(now.Add(-time.Second))))
	c := newChecker(r, false, &now)

	_, err := c.Check(context.Background(), tokenFor(era(0)))
	require.NoError(t, err)

	buyer := tokenFor(era(1))
	got, err := c.Check(context.Background(), buyer)

	require.NoError(t, err)
	assert.Same(t, buyer, got)
	assert.Equal(t, 2, r.callCount())
}

func TestAheadStillAheadIsStale(t *testing.T) {
	now := t0
	r := answers(ok(stateWith()))
	c := newChecker(r, false, &now)

	_, err := c.Check(context.Background(), tokenFor(era(0)))
	require.NoError(t, err)

	_, err = c.Check(context.Background(), tokenFor(era(1)))

	require.ErrorIs(t, err, ErrStale)
	assert.Equal(t, 2, r.callCount(), "one read bypassing the cache, no more")
}

// syncClock is a settable clock the checker's read goroutines may read while
// the test moves it.
type syncClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *syncClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *syncClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// TestAheadOfJoinedReadRereadsOnce pins the race in which the buyer's first
// check joins a read that started before the transfer was visible: the state
// it gets is not from the cache, but it is older than the check, so the check
// still reads once more before refusing.
func TestAheadOfJoinedReadRereadsOnce(t *testing.T) {
	clock := &syncClock{t: t0}
	r := &fakeReader{
		answers: []answer{ok(stateWith()), ok(stateWith(t0.Add(-time.Second)))},
		block:   make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	log := zerolog.Nop()
	c := NewChecker(r, false, &log)
	c.SetClock(clock.now)

	sellerErr := make(chan error, 1)
	go func() {
		_, err := c.Check(context.Background(), tokenFor(era(0)))
		sellerErr <- err
	}()
	<-r.entered
	clock.set(t0.Add(time.Second))
	buyerErr := make(chan error, 1)
	go func() {
		_, err := c.Check(context.Background(), tokenFor(era(1)))
		buyerErr <- err
	}()
	// Let the buyer's check join the seller's read before it answers.
	time.Sleep(20 * time.Millisecond)
	close(r.block)

	require.NoError(t, <-sellerErr)
	require.NoError(t, <-buyerErr)
	assert.Equal(t, 2, r.callCount())
}

func TestCacheLastsFiveSeconds(t *testing.T) {
	now := t0
	r := answers(ok(stateWith()))
	c := newChecker(r, false, &now)
	check := func() {
		t.Helper()
		_, err := c.Check(context.Background(), tokenFor(era(0)))
		require.NoError(t, err)
	}

	check()
	now = t0.Add(4 * time.Second)
	check()
	assert.Equal(t, 1, r.callCount())

	now = t0.Add(6 * time.Second)
	check()
	assert.Equal(t, 2, r.callCount())
}

func TestMissingEraSkippedUnlessRequired(t *testing.T) {
	now := t0

	// The control state is read even without an era: it decides whether the
	// car was deleted (delete_test.go). A live car's grants then take the
	// legacy path.
	t.Run("not required", func(t *testing.T) {
		r := answers(ok(stateWith()))
		c := newChecker(r, false, &now)
		tok := tokenFor(nil)
		before := testutil.ToFloat64(tokenEraMissingTotal)

		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		assert.Same(t, tok, got)
		assert.Equal(t, 1, r.callCount())
		assert.Equal(t, before+1, testutil.ToFloat64(tokenEraMissingTotal))
	})
	t.Run("required", func(t *testing.T) {
		r := answers(ok(stateWith()))
		c := newChecker(r, true, &now)
		before := testutil.ToFloat64(tokenEraMissingTotal)

		_, err := c.Check(context.Background(), tokenFor(nil))

		require.ErrorIs(t, err, ErrStale)
		assert.Equal(t, 1, r.callCount())
		assert.Equal(t, before, testutil.ToFloat64(tokenEraMissingTotal))
	})
	t.Run("unknown to the directory", func(t *testing.T) {
		r := answers(fail(fmt.Errorf("%w: x", client.ErrNotFound)))
		c := newChecker(r, false, &now)
		tok := tokenFor(nil)

		got, err := c.Check(context.Background(), tok)

		require.NoError(t, err)
		assert.Same(t, tok, got)
	})
}

func TestMixedErasRefused(t *testing.T) {
	now := t0
	mixed := func(a, b *uint64) *tokenclaims.Token {
		tok := tokenFor(a)
		tok.Grants = append(tok.Grants, tokenclaims.Grant{
			Subject: car, Abilities: []string{tokenclaims.AbilityLocationPrecise}, Era: b,
		})
		return tok
	}

	t.Run("eras 0 and 1", func(t *testing.T) {
		c := newChecker(answers(ok(stateWith())), false, &now)
		_, err := c.Check(context.Background(), mixed(era(0), era(1)))
		require.ErrorIs(t, err, ErrStale)
	})
	t.Run("era 0 and none", func(t *testing.T) {
		c := newChecker(answers(ok(stateWith())), false, &now)
		_, err := c.Check(context.Background(), mixed(era(0), nil))
		require.ErrorIs(t, err, ErrStale)
	})
}

func TestNotFoundIsStale(t *testing.T) {
	now := t0
	c := newChecker(answers(fail(fmt.Errorf("%w: x", client.ErrNotFound))), false, &now)

	_, err := c.Check(context.Background(), tokenFor(era(0)))

	require.ErrorIs(t, err, ErrStale)
}

// TestGoneIsStale: a deactivated DID is refused, not clipped at the last
// confirmed read, even with a confirmation on file.
func TestGoneIsStale(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith()), fail(fmt.Errorf("%w: x", client.ErrGone))), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)
	before := testutil.ToFloat64(controlUnavailableTotal)

	now = t0.Add(time.Minute)
	_, err = c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrStale)
	assert.Equal(t, before, testutil.ToFloat64(controlUnavailableTotal))
}

func TestUnavailableClipsAtLastConfirmedRead(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith()), fail(errors.New("connection refused"))), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))})
	tok.Grants = append(tok.Grants, tokenclaims.Grant{
		Subject: car, Abilities: []string{tokenclaims.AbilityCommandUnlock}, Era: era(0),
	})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)

	untouched, err := json.Marshal(tok)
	require.NoError(t, err)
	before := testutil.ToFloat64(controlUnavailableTotal)
	now = t0.Add(time.Minute)

	got, err := c.Check(context.Background(), tok)

	require.NoError(t, err)
	assert.NotSame(t, tok, got)
	require.Len(t, got.Grants, 1)
	assert.Equal(t, []string{tokenclaims.AbilityTelemetryRead}, got.Grants[0].Abilities)
	assert.Equal(t, tokenclaims.Windows{{Start: at(t0.Add(-time.Hour)), End: at(t0)}}, got.Grants[0].Windows)
	after, err := json.Marshal(tok)
	require.NoError(t, err)
	assert.JSONEq(t, string(untouched), string(after), "the input token is unchanged")
	assert.Equal(t, before+1, testutil.ToFloat64(controlUnavailableTotal))
}

func TestUnavailableWithoutEarlierRead(t *testing.T) {
	now := t0
	c := newChecker(answers(fail(errors.New("connection refused"))), false, &now)
	before := testutil.ToFloat64(controlUnavailableTotal)

	_, err := c.Check(context.Background(), tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))}))

	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, before+1, testutil.ToFloat64(controlUnavailableTotal))
}

func TestUnavailableAfterConfirmationExpires(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith()), fail(errors.New("connection refused"))), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)

	now = t0.Add(ConfirmedTTL)
	_, err = c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrUnavailable)
}

func TestUnavailableNothingLeft(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith()), fail(errors.New("connection refused"))), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(time.Minute))})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)

	now = t0.Add(time.Minute)
	_, err = c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrUnavailable)
}

// TestStaleThenOutageStaysStale: once a read has shown the sale, an outage
// does not revive the seller's token from the confirmation before it.
func TestStaleThenOutageStaysStale(t *testing.T) {
	now := t0
	c := newChecker(answers(
		ok(stateWith()),
		ok(stateWith(t0.Add(30*time.Second))),
		fail(errors.New("connection refused")),
	), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)

	now = t0.Add(time.Minute)
	_, err = c.Check(context.Background(), tok)
	require.ErrorIs(t, err, ErrStale)

	now = t0.Add(2 * time.Minute)
	got, err := c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrStale)
	assert.Nil(t, got)
}

// TestDeactivatedThenOutageRefused: once a read has shown the car deactivated,
// an outage does not serve its old grants from the confirmation before it.
func TestDeactivatedThenOutageRefused(t *testing.T) {
	now := t0
	ended := t0.Add(30 * time.Second)
	c := newChecker(answers(
		ok(stateWith()),
		ok(&control.State{DID: car, Deactivated: true, Eras: []control.Era{{Number: 0, End: &ended}}}),
		fail(errors.New("connection refused")),
	), false, &now)
	tok := tokenFor(era(0), tokenclaims.Window{Start: at(t0.Add(-time.Hour))})
	_, err := c.Check(context.Background(), tok)
	require.NoError(t, err)

	now = t0.Add(time.Minute)
	_, err = c.Check(context.Background(), tok)
	require.ErrorIs(t, err, ErrStale)

	now = t0.Add(2 * time.Minute)
	got, err := c.Check(context.Background(), tok)

	require.ErrorIs(t, err, ErrStale)
	assert.Nil(t, got)
}

func TestConcurrentChecksReadOnce(t *testing.T) {
	now := t0
	r := &fakeReader{
		answers: []answer{ok(stateWith())},
		block:   make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	c := newChecker(r, false, &now)

	var wg sync.WaitGroup
	errs := make([]error, 50)
	for i := range errs {
		wg.Go(func() {
			_, errs[i] = c.Check(context.Background(), tokenFor(era(0)))
		})
	}
	<-r.entered
	// Let the other checks reach the in-flight read before it answers.
	time.Sleep(20 * time.Millisecond)
	close(r.block)
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, 1, r.callCount())
}

func TestCanceledCallerDoesNotFailOthers(t *testing.T) {
	now := t0
	r := &fakeReader{
		answers: []answer{ok(stateWith())},
		block:   make(chan struct{}),
		entered: make(chan struct{}, 1),
	}
	c := newChecker(r, false, &now)

	first, cancel := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, err := c.Check(first, tokenFor(era(0)))
		firstErr <- err
	}()
	<-r.entered
	secondErr := make(chan error, 1)
	go func() {
		_, err := c.Check(context.Background(), tokenFor(era(0)))
		secondErr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	require.ErrorIs(t, <-firstErr, context.Canceled)
	close(r.block)

	require.NoError(t, <-secondErr)
	assert.Equal(t, 1, r.callCount())
}

func TestConfirmedIsBounded(t *testing.T) {
	now := t0
	c := newChecker(answers(ok(stateWith())), false, &now)
	confirm := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			_, err := c.Check(context.Background(), tokenForSubject(fmt.Sprintf("did:dimo:car%d", i), era(0)))
			require.NoError(t, err)
		}
	}

	confirm(0, 3000)
	now = t0.Add(ConfirmedTTL + time.Minute)
	confirm(3000, 6000)

	c.mu.Lock()
	defer c.mu.Unlock()
	assert.Less(t, len(c.confirmed), 3100)
}
