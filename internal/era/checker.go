// Package era refuses access tokens whose grants were evaluated in a control
// era the vehicle has since left: after a sale, a revoke-since or a tombstone
// (did-directory spec 2026-12-02, decisions 44 and 46).
//
// Each grant carries the era the org host evaluated it in. The checker reads
// the vehicle's control state from the directory, cached for CacheTTL, and
// compares the grant's era with the era in force now. It uses EraAt, never
// State.Current: a transfer's effectiveAt may lie up to 5 minutes ahead of the
// registry clock, and until then the seller still holds the car.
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
// cache rather than the directory.
type reading struct {
	state     *control.State
	fetchedAt time.Time
	cached    bool
}

// confirmation records what the latest successful read, fetched at at, found
// in force: era, or no era at all when none is set (a deactivated DID).
type confirmation struct {
	era  uint64
	none bool
	at   time.Time
}

// NewChecker returns a checker reading control state from r. With requireEra
// set, a grant without an era is refused as stale; otherwise its subject is
// served unchecked and counted.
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

// Check verifies every subject's grant era. It returns tok itself when the
// eras are current, a copy with clipped grants when control state could not be
// read but an earlier read confirmed the era, or an error wrapping ErrStale or
// ErrUnavailable. It never modifies tok.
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
	var clips map[string]time.Time
	for _, subject := range tok.Subjects() {
		grantEra, ok, err := subjectEra(tok, subject)
		if err != nil {
			return nil, err
		}
		if !ok {
			if c.requireEra {
				return nil, fmt.Errorf("%w: %s: grants carry no era", ErrStale, subject)
			}
			tokenEraMissingTotal.Inc()
			continue
		}
		clipAt, err := c.verify(ctx, subject, grantEra, now)
		if err != nil {
			return nil, err
		}
		if clipAt != nil {
			if clips == nil {
				clips = map[string]time.Time{}
			}
			clips[subject] = *clipAt
		}
	}
	if clips == nil {
		return tok, nil
	}
	out := clipped(tok, clips)
	if len(out.Grants) == 0 {
		return nil, fmt.Errorf("%w: nothing granted before the last confirmed read", ErrUnavailable)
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

// verify compares subject's grant era with the era in force at now. It returns
// nil when they match, and the time to clip the subject's grants at when the
// state cannot be read but the last read found this era in force.
func (c *Checker) verify(ctx context.Context, subject string, grantEra uint64, now time.Time) (*time.Time, error) {
	r, err := c.read(ctx, subject, now, false)
	if err != nil {
		return c.unreadable(ctx, subject, grantEra, now, err)
	}
	e := c.observe(subject, r, now)
	if e != nil && grantEra > e.Number && (r.cached || r.fetchedAt.Before(now)) {
		// The host saw a newer era than this state holds, as for the
		// buyer's first token after a sale: the state came from the cache,
		// or from a read this check joined that began before it and may
		// predate the transfer. Read once more, past the cache, before
		// refusing it. A read this check began itself is not repeated.
		if r, err = c.read(ctx, subject, now, true); err != nil {
			return c.unreadable(ctx, subject, grantEra, now, err)
		}
		e = c.observe(subject, r, now)
	}
	switch {
	case e == nil:
		return nil, fmt.Errorf("%w: %s has no control era in force", ErrStale, subject)
	case grantEra != e.Number:
		return nil, fmt.Errorf("%w: %s: grant era %d, era in force %d", ErrStale, subject, grantEra, e.Number)
	}
	return nil, nil
}

// observe returns the era r finds in force at now, and records it whatever
// the grant says: an outage must never vouch for an era the latest read had
// already ended.
func (c *Checker) observe(subject string, r reading, now time.Time) *control.Era {
	e := r.state.EraAt(now)
	c.confirm(subject, e, r.fetchedAt, now)
	return e
}

// unreadable decides a subject whose control state could not be read: an
// unknown or deactivated DID is stale. Otherwise the last successful read
// decides (decision 44): a grant behind the era it found in force, or for a
// DID it found with none, is stale; a grant for that era is clipped at the
// read; anything else, or no read within ConfirmedTTL, is refused with
// control_unavailable.
func (c *Checker) unreadable(ctx context.Context, subject string, grantEra uint64, now time.Time, err error) (*time.Time, error) {
	if errors.Is(err, client.ErrNotFound) || errors.Is(err, client.ErrGone) {
		return nil, fmt.Errorf("%w: %w", ErrStale, err)
	}
	if ctx.Err() != nil {
		// The caller has gone, so nothing is served and nothing is counted.
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	controlUnavailableTotal.Inc()
	c.mu.Lock()
	cf, ok := c.confirmed[subject]
	c.mu.Unlock()
	log := c.log.Warn().Err(err).Str("subject", subject)
	switch {
	case !ok || now.Sub(cf.at) >= ConfirmedTTL || (!cf.none && grantEra > cf.era):
		log.Msg("control state unreadable and the last read vouches for no such era: refusing with control_unavailable")
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case cf.none:
		log.Time("readAt", cf.at).Msg("control state unreadable; the last read found no era in force: refusing as stale")
		return nil, fmt.Errorf("%w: %s had no control era in force at the last read: %w", ErrStale, subject, err)
	case grantEra < cf.era:
		log.Time("readAt", cf.at).Msg("control state unreadable; the last read found a later era: refusing as stale")
		return nil, fmt.Errorf("%w: %s: grant era %d, era in force at the last read %d: %w", ErrStale, subject, grantEra, cf.era, err)
	}
	log.Time("clipAt", cf.at).Msg("control state unreadable: clipping grants at the last confirmed read")
	return &cf.at, nil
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

// fetch reads subject's control state from the directory and caches it.
func (c *Checker) fetch(ctx context.Context, subject string) (reading, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), readTimeout)
	defer cancel()
	fetchedAt := c.now()
	start := time.Now()
	state, err := c.reader.Control(ctx, subject)
	controlReadSeconds.WithLabelValues(readResult(err)).Observe(time.Since(start).Seconds())
	if err != nil {
		return reading{}, err
	}
	r := reading{state: state, fetchedAt: fetchedAt}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A bypass and a plain read of the same subject can finish out of order;
	// keep the later one.
	if cur, ok := c.cache[subject]; !ok || !cur.fetchedAt.After(fetchedAt) {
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

// confirm records that a read fetched at at found era in force for subject,
// or no era when it is nil, keeping whichever read is later. A deactivated
// DID is recorded rather than forgotten, so that a check still holding an
// older read cannot restore the era it ended.
func (c *Checker) confirm(subject string, era *control.Era, at, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.confirmed[subject]; ok && cur.at.After(at) {
		return
	}
	cf := confirmation{none: era == nil, at: at}
	if era != nil {
		cf.era = era.Number
	}
	c.confirmed[subject] = cf
	sweep(c.confirmed, &c.nextConfirmedSweep, func(cf confirmation) bool { return now.Sub(cf.at) >= ConfirmedTTL })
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
// which no earlier read can vouch for, so it is dropped, as is a grant with no
// window left.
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
