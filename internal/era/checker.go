// Package era refuses access tokens whose grants were evaluated in a control
// era the vehicle has since left: after a sale, a revoke-since or a tombstone
// (did-directory spec 2026-12-02, decisions 44 and 46), and applies a car's
// deletion, soft or hard, to the grants that carry no era.
//
// Each grant carries the era the org host evaluated it in. The checker reads
// the vehicle's control state from the directory, cached for CacheTTL, for
// every subject in the token, and decides its grants by these rules, in order:
//
//  1. The car is hard-deleted: a grant in any era the delete covers (the final
//     era and the eras back to hardDeletedFrom) is stale, whatever
//     REQUIRE_GRANT_ERA says. Grants without an era keep only their windows
//     before hardDeletedFrom, where the deleted history starts, and lose their live
//     abilities; with no hardDeletedFrom (hard from genesis) they are stale.
//  2. The grant carries an era: it must be the era in force now. The checker
//     uses EraAt, never State.Current: a transfer's effectiveAt may lie up to
//     5 minutes ahead of the registry clock, and until then the seller still
//     holds the car.
//  3. Soft-deleted: no era on the grant, the DID deactivated, no era in force,
//     and the token issued at or after the final era's end. The host leaves the
//     era out only then, so the grants keep their windows up to that end and
//     lose their live abilities.
//  4. Otherwise a grant without an era is stale under REQUIRE_GRANT_ERA, and
//     served unchecked without it.
//
// A subject a deletion leaves with nothing is stale.
package era

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"golang.org/x/sync/singleflight"
)

// ControlReader reads a DID's control state: pkg/client.Client from
// did-directory.
type ControlReader interface {
	Control(ctx context.Context, did string) (*control.State, error)
}

var (
	// ErrStale refuses a token whose grant era is not the era in force, whose
	// grants for one subject disagree on their era, or whose subject the
	// directory does not know or has deactivated. The caller must exchange
	// again.
	ErrStale = errors.New("token_stale")
	// ErrUnavailable refuses a request when control state cannot be read and
	// no earlier read vouches for anything the token grants.
	ErrUnavailable = errors.New("control_unavailable")
)

const (
	// CacheTTL is how long a control state read is reused.
	CacheTTL = 5 * time.Second
	// ConfirmedTTL is how long a confirmed era vouches for clipped grants
	// while the directory cannot be read: the longest token lifetime, plus
	// margin. A token older than that has expired anyway.
	ConfirmedTTL = 2*time.Hour + 10*time.Minute
)

// readTimeout bounds one directory read. The read is shared by every check
// waiting on it, so it does not stop when one of them gives up; without a
// bound of its own, a hung directory would hold all of them for the client's
// 30 seconds.
const readTimeout = 3 * time.Second

// minSweep is the size below which the checker's maps are not swept.
const minSweep = 1024

// Checker checks grant eras against the vehicle's control state. It is safe
// for concurrent use.
type Checker struct {
	reader     ControlReader
	requireEra bool
	log        *zerolog.Logger
	now        func() time.Time

	reads singleflight.Group

	mu                 sync.Mutex
	cache              map[string]reading
	confirmed          map[string]confirmation
	nextCacheSweep     int
	nextConfirmedSweep int
}

// reading is one control state read. cached is set when it came from the
// cache rather than the directory. notHeld is set when the directory answered
// 404: it does not hold the DID, and state is then empty. A 404 is cached and
// confirmed like any read.
type reading struct {
	state     *control.State
	fetchedAt time.Time
	cached    bool
	notHeld   bool
}

// confirmation records what the latest successful read, fetched at at, found
// in force: era, or no era at all when none is set (a deactivated DID, or one
// the directory does not hold, when notHeld is set). When the DID was
// deactivated, closed is the state the read found: a tombstone is final, so
// that state holds for good, and while the directory cannot be read every rule
// is applied to it as to a fresh read.
type confirmation struct {
	era     uint64
	none    bool
	notHeld bool
	at      time.Time
	closed  *control.State
}

// verdict is what the checker decided for one subject's grants.
type verdict struct {
	// clipAt, when set, keeps only the subject's windows before it and drops
	// its live grants.
	clipAt *time.Time
	// deleted marks clipAt as a deleted car's cut rather than an outage's last
	// confirmed read: a subject it leaves with nothing is stale.
	deleted bool
	// served is the counter that takes one once the token is served, or nil.
	served prometheus.Counter
}

// NewChecker returns a checker reading control state from r. With requireEra
// set, a grant without an era is refused as stale unless its car was deleted
// (rules 1 and 3); otherwise its subject is served unchecked and counted.
func NewChecker(r ControlReader, requireEra bool, log *zerolog.Logger) *Checker {
	if log == nil {
		nop := zerolog.Nop()
		log = &nop
	}
	return &Checker{
		reader:     r,
		requireEra: requireEra,
		log:        log,
		now:        time.Now,
		cache:      map[string]reading{},
		confirmed:  map[string]confirmation{},
	}
}

// SetClock replaces the clock the checker reads, for tests. Call it before the
// checker is shared.
func (c *Checker) SetClock(now func() time.Time) { c.now = now }

// Check verifies every subject's grants. It returns tok itself when the eras
// are current, a copy with clipped grants when a car was deleted or control
// state could not be read but an earlier read confirmed the era, or an error
// wrapping ErrStale or ErrUnavailable. It never modifies tok.
func (c *Checker) Check(ctx context.Context, tok *tokenclaims.Token) (*tokenclaims.Token, error) {
	out, err := c.check(ctx, tok)
	if errors.Is(err, ErrStale) {
		tokenStaleTotal.Inc()
		c.log.Debug().Err(err).Msg("token refused: control era moved")
	}
	return out, err
}

func (c *Checker) check(ctx context.Context, tok *tokenclaims.Token) (*tokenclaims.Token, error) {
	now := c.now()
	subjects := tok.Subjects()
	verdicts := make([]verdict, len(subjects))
	var clips map[string]time.Time
	for i, subject := range subjects {
		grantEra, ok, err := subjectEra(tok, subject)
		if err != nil {
			return nil, err
		}
		var v verdict
		if ok {
			v, err = c.verify(ctx, subject, grantEra, now)
		} else {
			v, err = c.verifyEraless(ctx, tok, subject, now)
		}
		if err != nil {
			return nil, err
		}
		verdicts[i] = v
		if v.clipAt != nil {
			if clips == nil {
				clips = map[string]time.Time{}
			}
			clips[subject] = *v.clipAt
		}
	}
	out := tok
	if clips != nil {
		out = clipped(tok, clips)
		for i, subject := range subjects {
			if verdicts[i].deleted && !out.Covers(subject) {
				return nil, fmt.Errorf("%w: %s was deleted, and nothing the token grants on it lies before the cut", ErrStale, subject)
			}
		}
		if len(out.Grants) == 0 {
			return nil, fmt.Errorf("%w: nothing granted before the last confirmed read", ErrUnavailable)
		}
	}
	for _, v := range verdicts {
		if v.served != nil {
			v.served.Inc()
		}
	}
	return out, nil
}

// subjectEra returns the era subject's grants carry, and false when none
// carries one. Grants for one subject that disagree, one with an era and one
// without included, are stale: dauth stamps every grant in a token with the
// same era.
func subjectEra(tok *tokenclaims.Token, subject string) (uint64, bool, error) {
	var first *uint64
	seen := false
	for _, g := range tok.Grants {
		if g.Subject != subject {
			continue
		}
		if !seen {
			first, seen = g.Era, true
			continue
		}
		if (first == nil) != (g.Era == nil) || (first != nil && *first != *g.Era) {
			return 0, false, fmt.Errorf("%w: %s: grants carry different eras", ErrStale, subject)
		}
	}
	if first == nil {
		return 0, false, nil
	}
	return *first, true, nil
}

// verify decides grants that carry an era: rule 1, then rule 2, which compares
// the grant era with the era in force at now. It returns an empty verdict when
// they match, and the time to clip the subject's grants at when the state
// cannot be read but the last read found this era in force.
func (c *Checker) verify(ctx context.Context, subject string, grantEra uint64, now time.Time) (verdict, error) {
	r, err := c.read(ctx, subject, now, false)
	if err != nil {
		return c.unreadable(ctx, subject, grantEra, now, err)
	}
	e := c.observe(subject, r, now)
	if ((e != nil && grantEra > e.Number) || r.notHeld) && (r.cached || r.fetchedAt.Before(now)) {
		// The host saw a newer era than this state holds, as for the
		// buyer's first token after a sale: the state came from the cache,
		// or from a read this check joined that began before it and may
		// predate the transfer. Read once more, past the cache, before
		// refusing it; a DID the directory did not hold may have appeared
		// since. A read this check began itself is not repeated.
		if r, err = c.read(ctx, subject, now, true); err != nil {
			return c.unreadable(ctx, subject, grantEra, now, err)
		}
		e = c.observe(subject, r, now)
	}
	if r.notHeld {
		return verdict{}, fmt.Errorf("%w: %w: %s", ErrStale, client.ErrNotFound, subject)
	}
	if err := judgeEra(subject, r.state, e, grantEra); err != nil {
		return verdict{}, err
	}
	return verdict{}, nil
}

// judgeEra applies rules 1 and 2 to a grant era on st, whose era in force at
// the time of the check is e.
func judgeEra(subject string, st *control.State, e *control.Era, grantEra uint64) error {
	if err := refuseHardDeletedEra(subject, st, grantEra); err != nil {
		return err
	}
	switch {
	case e == nil:
		return fmt.Errorf("%w: %s has no control era in force", ErrStale, subject)
	case grantEra != e.Number:
		return fmt.Errorf("%w: %s: grant era %d, era in force %d", ErrStale, subject, grantEra, e.Number)
	}
	return nil
}

// refuseHardDeletedEra is rule 1 for a grant that carries an era: on a
// hard-deleted car, every era the hard delete covers is refused for everybody,
// its controller included, even before the tombstone's effectiveAt. The final
// era is always covered; the delete reaches back through eras opened by a
// revoke-since or an erasable sale, to hardDeletedFrom. A token minted after a
// sale for the seller's retained history carries the buyer's era, the final
// one, and is refused here too; once the host leaves the era out, the seller's
// history is served by rule 1 for grants without one.
func refuseHardDeletedEra(subject string, st *control.State, grantEra uint64) error {
	if eraHardDeleted(st, grantEra) {
		return fmt.Errorf("%w: %s was hard-deleted in era %d, the grant's", ErrStale, subject, grantEra)
	}
	return nil
}

// eraHardDeleted mirrors control.State.EraHardDeleted (did-directory #52)
// branch for branch; replace with the library call once dq depends on a
// release that has it. It reports whether the hard delete refuses era n: the
// car was hard-deleted and either HardDeletedFrom is nil (the whole history)
// or era n has a start that is not before HardDeletedFrom. An era the state
// does not hold is refused on a hard-deleted car, whatever HardDeletedFrom
// says: nothing shows it lies before the deleted history, so it fails safe.
func eraHardDeleted(st *control.State, n uint64) bool {
	if st == nil || !st.HardDeleted {
		return false
	}
	if st.HardDeletedFrom == nil {
		return true
	}
	for i := range st.Eras {
		if e := &st.Eras[i]; e.Number == n {
			return e.Start != nil && !e.Start.Before(*st.HardDeletedFrom)
		}
	}
	return true
}

// verifyEraless decides grants that carry no era: rules 1, 3 and 4 on the
// subject's control state.
func (c *Checker) verifyEraless(ctx context.Context, tok *tokenclaims.Token, subject string, now time.Time) (verdict, error) {
	r, err := c.read(ctx, subject, now, false)
	if err != nil {
		return c.unreadableEraless(ctx, tok, subject, now, err)
	}
	c.observe(subject, r, now)
	if c.requireEra && !r.state.Deactivated && (r.cached || r.fetchedAt.Before(now)) && issuedSince(tok, r.fetchedAt) {
		// Rule 4 would refuse this token, but it was issued after the
		// reading, so it may be the host's answer for a car deleted since:
		// read once more, past the cache, before refusing it.
		if r, err = c.read(ctx, subject, now, true); err != nil {
			return c.unreadableEraless(ctx, tok, subject, now, err)
		}
		c.observe(subject, r, now)
	}
	return c.eraless(tok, subject, r.state, now)
}

// eraless applies rules 1, 3 and 4 to subject's grants without an era, on st.
func (c *Checker) eraless(tok *tokenclaims.Token, subject string, st *control.State, now time.Time) (verdict, error) {
	if st.HardDeleted {
		// Rule 1. An absent hardDeletedFrom is the genesis era, open at the
		// front: the whole history is the deleted era's.
		//
		// Neither iat nor REQUIRE_GRANT_ERA matters here. So under
		// REQUIRE_GRANT_ERA a token without an era minted before the delete,
		// stale while the car was live (rule 4), is served once the car is
		// hard-deleted, cut at hardDeletedFrom. That is safe: nothing at or
		// after hardDeletedFrom is served, and what is left is the earlier
		// eras' history the host keeps for retained grants. The only such
		// tokens are from before dauth stamped eras (#33), and the rollout
		// rule (REQUIRE_GRANT_ERA on 2 hours after that, the longest token
		// lifetime) means none is alive by then. It must not depend on iat:
		// the host leaves the era out of the seller's history from the moment
		// the hard delete is accepted, before its effectiveAt.
		if st.HardDeletedFrom == nil {
			return verdict{}, fmt.Errorf("%w: %s was hard-deleted from genesis", ErrStale, subject)
		}
		from := *st.HardDeletedFrom
		return verdict{clipAt: &from, deleted: true, served: tokenClosedEraTotal.WithLabelValues(control.DeleteModeHard)}, nil
	}
	if end := closedEnd(st, now); end != nil && issuedSince(tok, *end) {
		// Rule 3.
		return verdict{clipAt: end, deleted: true, served: tokenClosedEraTotal.WithLabelValues(control.DeleteModeSoft)}, nil
	}
	// Rule 4.
	if c.requireEra {
		return verdict{}, fmt.Errorf("%w: %s: grants carry no era", ErrStale, subject)
	}
	return verdict{served: tokenEraMissingTotal}, nil
}

// closedEnd returns the end of st's final era when st is deactivated and no
// era is in force at now, and nil otherwise.
func closedEnd(st *control.State, now time.Time) *time.Time {
	if !st.Deactivated || st.EraAt(now) != nil {
		return nil
	}
	final := st.FinalEra()
	if final == nil || final.End == nil {
		return nil
	}
	end := *final.End
	return &end
}

// issuedSince reports whether tok was issued at or after t. An iat is whole
// seconds, so t is truncated to the second: a token minted after an era that
// ended part-way through a second must not read as minted before it. A token
// without an iat was not.
func issuedSince(tok *tokenclaims.Token, t time.Time) bool {
	return tok.IssuedAt != nil && !tok.IssuedAt.Before(t.Truncate(time.Second))
}

// observe returns the era r finds in force at now, and records it whatever
// the grant says: an outage must never vouch for an era the latest read had
// already ended.
func (c *Checker) observe(subject string, r reading, now time.Time) *control.Era {
	e := r.state.EraAt(now)
	c.confirm(subject, r, e, now)
	return e
}

// unreadable decides a subject whose control state could not be read: a
// deactivated DID (410) is stale. Otherwise the last successful read within
// ConfirmedTTL decides (decision 44). When it found the DID deactivated, that
// state is final, so the grant is judged on it at now exactly as a fresh read
// would judge it, soft or hard. Otherwise a grant behind the era it found in
// force, or for a DID it found with none or did not hold, is stale; a grant
// for that era is clipped at the read; anything else, or no such read, is
// refused with control_unavailable.
func (c *Checker) unreadable(ctx context.Context, subject string, grantEra uint64, now time.Time, err error) (verdict, error) {
	if errors.Is(err, client.ErrGone) {
		return verdict{}, fmt.Errorf("%w: %w", ErrStale, err)
	}
	if ctx.Err() != nil {
		// The caller has gone, so nothing is served and nothing is counted.
		return verdict{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	controlUnavailableTotal.Inc()
	cf, ok := c.lastConfirmed(subject, now)
	log := c.log.Warn().Err(err).Str("subject", subject)
	if ok && cf.closed != nil {
		if judged := judgeEra(subject, cf.closed, cf.closed.EraAt(now), grantEra); judged != nil {
			log.Time("readAt", cf.at).Bool("hard", cf.closed.HardDeleted).Msg("control state unreadable; judged on the deleted car's final state: refusing as stale")
			return verdict{}, fmt.Errorf("%w (control state unreadable: %w)", judged, err)
		}
		log.Time("readAt", cf.at).Msg("control state unreadable; judged on the deleted car's final state: the era is still in force")
		return verdict{}, nil
	}
	switch {
	case !ok || (!cf.none && grantEra > cf.era):
		log.Msg("control state unreadable and the last read vouches for no such era: refusing with control_unavailable")
		return verdict{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case cf.none:
		log.Time("readAt", cf.at).Msg("control state unreadable; the last read found no era in force: refusing as stale")
		return verdict{}, fmt.Errorf("%w: %s had no control era in force at the last read: %w", ErrStale, subject, err)
	case grantEra < cf.era:
		log.Time("readAt", cf.at).Msg("control state unreadable; the last read found a later era: refusing as stale")
		return verdict{}, fmt.Errorf("%w: %s: grant era %d, era in force at the last read %d: %w", ErrStale, subject, grantEra, cf.era, err)
	}
	log.Time("clipAt", cf.at).Msg("control state unreadable: clipping grants at the last confirmed read")
	at := cf.at
	return verdict{clipAt: &at}, nil
}

// unreadableEraless decides grants without an era whose control state could
// not be read. A 410 is stale, as for a grant with an era. Otherwise the last
// successful read within ConfirmedTTL decides: a deletion it found is final,
// so rules 1 and 3 apply to the state it read; a live car, or a DID the
// directory did not hold and so never deleted, takes rule 4. With no such
// read, a deleted car's grants cannot be told apart, so the request is refused
// with control_unavailable.
func (c *Checker) unreadableEraless(ctx context.Context, tok *tokenclaims.Token, subject string, now time.Time, err error) (verdict, error) {
	switch {
	case errors.Is(err, client.ErrGone):
		return verdict{}, fmt.Errorf("%w: %w", ErrStale, err)
	case ctx.Err() != nil:
		return verdict{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	controlUnavailableTotal.Inc()
	cf, ok := c.lastConfirmed(subject, now)
	log := c.log.Warn().Err(err).Str("subject", subject)
	switch {
	case !ok:
		log.Msg("control state unreadable and no recent read for a grant without an era: refusing with control_unavailable")
		return verdict{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case cf.closed != nil:
		log.Time("readAt", cf.at).Bool("hard", cf.closed.HardDeleted).Msg("control state unreadable; the last read found the car deleted: applying the delete rules to it")
		return c.eraless(tok, subject, cf.closed, now)
	}
	if c.requireEra && issuedSince(tok, cf.at) {
		// Rule 4 would refuse the token, but it was issued after the last
		// read, so it may be the host's answer for a car deleted since, which
		// dq cannot know.
		log.Time("readAt", cf.at).Msg("control state unreadable and the token is newer than the last read: refusing with control_unavailable")
		return verdict{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	log.Time("readAt", cf.at).Bool("notHeld", cf.notHeld).Msg("control state unreadable; the last read found the car live or not held")
	return c.eraless(tok, subject, &control.State{DID: subject}, now)
}

// lastConfirmed returns subject's latest confirmation, when it is under
// ConfirmedTTL old.
func (c *Checker) lastConfirmed(subject string, now time.Time) (confirmation, bool) {
	c.mu.Lock()
	cf, ok := c.confirmed[subject]
	c.mu.Unlock()
	if !ok || now.Sub(cf.at) >= ConfirmedTTL {
		return confirmation{}, false
	}
	return cf, true
}

// read returns subject's control state: from the cache while it is under
// CacheTTL old, unless bypass is set, and otherwise from the directory, one
// read per subject at a time however many checks wait on it.
func (c *Checker) read(ctx context.Context, subject string, now time.Time, bypass bool) (reading, error) {
	key := subject
	if bypass {
		// A DID holds no space, so this never collides with a subject key.
		key = "bypass " + subject
	} else if r, ok := c.cached(subject, now); ok {
		return r, nil
	}
	ch := c.reads.DoChan(key, func() (any, error) {
		if !bypass {
			// A read that finished after this check missed the cache has
			// filled it already.
			if r, ok := c.cached(subject, now); ok {
				return r, nil
			}
		}
		return c.fetch(ctx, subject)
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return reading{}, res.Err
		}
		return res.Val.(reading), nil
	case <-ctx.Done():
		return reading{}, ctx.Err()
	}
}

func (c *Checker) cached(subject string, now time.Time) (reading, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.cache[subject]
	if !ok || now.Sub(r.fetchedAt) >= CacheTTL {
		return reading{}, false
	}
	r.cached = true
	return r, true
}

// fetch reads subject's control state from the directory and caches it. A
// 404 is an answer, not a failure: it is returned and cached as a reading
// with notHeld set, so a DID the directory does not hold is not read again on
// every check.
func (c *Checker) fetch(ctx context.Context, subject string) (reading, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readTimeout)
	defer cancel()
	fetchedAt := c.now()
	start := time.Now()
	state, err := c.reader.Control(ctx, subject)
	controlReadSeconds.WithLabelValues(readResult(err)).Observe(time.Since(start).Seconds())
	notHeld := errors.Is(err, client.ErrNotFound)
	if err != nil && !notHeld {
		return reading{}, err
	}
	if notHeld {
		state = &control.State{DID: subject}
	}
	r := reading{state: state, fetchedAt: fetchedAt, notHeld: notHeld}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A bypass and a plain read of the same subject can finish out of order;
	// keep the later one.
	// A cached tombstone is final too: a later read of a live car does not
	// replace it.
	if cur, ok := c.cache[subject]; !ok || (!cur.fetchedAt.After(fetchedAt) && (!cur.state.Deactivated || state.Deactivated)) {
		c.cache[subject] = r
	}
	sweep(c.cache, &c.nextCacheSweep, func(e reading) bool { return fetchedAt.Sub(e.fetchedAt) >= CacheTTL })
	return r, nil
}

func readResult(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, client.ErrNotFound):
		return "not_found"
	case errors.Is(err, client.ErrGone):
		return "gone"
	default:
		return "error"
	}
}

// confirm records that read r found era in force for subject, or no era when
// it is nil, whether the directory held the DID, and r's state itself when it
// is deactivated, keeping whichever read is later. A deactivated DID is
// recorded rather than forgotten, so that a check still holding an older read
// cannot restore the era it ended.
func (c *Checker) confirm(subject string, r reading, era *control.Era, now time.Time) {
	at := r.fetchedAt
	c.mu.Lock()
	defer c.mu.Unlock()
	cf := confirmation{none: era == nil, notHeld: r.notHeld, at: at}
	if era != nil {
		cf.era = era.Number
	}
	if cur, ok := c.confirmed[subject]; ok {
		switch {
		case cur.at.After(at):
			return
		case cur.closed != nil && !r.state.Deactivated:
			// A tombstone is final: a later read of a live car, a lagging
			// mirror or a restored store, does not undo it.
			return
		case cur.at.Equal(at) && !outranks(cf, cur):
			// Two checks sharing one reading may compute the era in force
			// on either side of a transfer's effectiveAt: keep the later.
			return
		}
	}
	if r.state.Deactivated {
		cf.closed = r.state
	}
	c.confirmed[subject] = cf
	sweep(c.confirmed, &c.nextConfirmedSweep, func(cf confirmation) bool { return now.Sub(cf.at) >= ConfirmedTTL })
}

// outranks reports whether a, from the same reading as b, is the later
// finding: no era in force outranks any era, and a higher era a lower one.
func outranks(a, b confirmation) bool {
	switch {
	case a.none != b.none:
		return a.none
	case a.none:
		return false
	}
	return a.era > b.era
}

// sweep drops the entries of m that expired reports, but only once m has
// doubled since the last sweep (minimum minSweep), as orgfeed.DirectoryKeys
// does in did-directory: subjects no longer read do not grow m without bound,
// and the cost per insert stays constant.
func sweep[V any](m map[string]V, next *int, expired func(V) bool) {
	if len(m) < *next {
		return
	}
	for k, v := range m {
		if expired(v) {
			delete(m, k)
		}
	}
	*next = max(2*len(m), minSweep)
}

// clipped returns a copy of tok in which each subject in clips keeps only the
// windows before its clip time. A grant without windows is a live ability,
// which neither an earlier read nor a deleted car can vouch for, so it is
// dropped, as is a grant with no window left.
func clipped(tok *tokenclaims.Token, clips map[string]time.Time) *tokenclaims.Token {
	out := *tok
	out.Grants = make([]tokenclaims.Grant, 0, len(tok.Grants))
	for _, g := range tok.Grants {
		at, ok := clips[g.Subject]
		if !ok {
			out.Grants = append(out.Grants, g)
			continue
		}
		if len(g.Windows) == 0 {
			continue
		}
		ws := g.Windows.ClampOpen(nil, &at)
		if len(ws) == 0 {
			continue
		}
		g.Windows = ws
		out.Grants = append(out.Grants, g)
	}
	return &out
}
