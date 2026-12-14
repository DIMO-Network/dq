// latest_kv_erasure_test.go covers the signals-latest KV half of a car
// erasure: with LATEST_KV_NEGATIVE=serve a missing key reads as "no data", so
// deleting the key alone would hide the car's earlier-era latest values. The
// key is deleted and refolded from the recomputed rollup plus the tail.
package tests

import (
	"context"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/app"
	"github.com/DIMO-Network/dq/internal/latestkv"
	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newKVEraseMaterializer drains the erase fixture with KV writes on, refreshes
// the daily rollup to today and returns the materializer plus a negative-serve
// reader over the bucket.
func newKVEraseMaterializer(t *testing.T, ctx context.Context, svc *duck.Service, store *latestkv.Store, f eraseFixture) (*materializer.DuckLakeMaterializer, *duck.Queries) {
	t.Helper()
	db := svc.DB()
	mat, runner := newRunner(t, db)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	require.Equal(t, 6, drainRunner(t, ctx, runner))
	refreshRollup(t, ctx, mat, f.today)
	return mat, negativeQueries(t, svc, store, duck.KVNegativeServe)
}

func kvSpeed(t *testing.T, ctx context.Context, store *latestkv.Store, subject string) (latestkv.SignalValue, bool) {
	t.Helper()
	entry, err := store.GetEntry(ctx, subject)
	require.NoError(t, err)
	if entry == nil {
		return latestkv.SignalValue{}, false
	}
	sv, ok := entry.Signals["speed"]
	return sv, ok
}

func servedSpeed(t *testing.T, ctx context.Context, q *duck.Queries, subject string) (float64, time.Time, bool) {
	t.Helper()
	got, err := q.GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	for _, s := range got {
		if s.Data.Name == "speed" {
			return s.Data.ValueNumber, s.Data.Timestamp, true
		}
	}
	return 0, time.Time{}, false
}

func TestLatestKV_EraseSubjectRefolds(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "erase-refold")
	f := seedEraseFixture(t, svc, "kve")
	mat, negQ := newKVEraseMaterializer(t, ctx, svc, store, f)
	before, after := f.T.Add(-time.Hour), f.T.Add(time.Hour)

	sv, ok := kvSpeed(t, ctx, store, f.s)
	require.True(t, ok)
	require.True(t, sv.TS.Equal(after), "the KV holds S's T+1h reading before the erasure")
	require.InDelta(t, 50.0, sv.Num, 1e-9)

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	sv, ok = kvSpeed(t, ctx, store, f.s)
	require.True(t, ok, "S's key is refolded, not left missing (a miss would serve \"no data\")")
	assert.True(t, sv.TS.Equal(before), "the key holds the T-1h reading, got %s", sv.TS)
	assert.InDelta(t, 40.0, sv.Num, 1e-9)

	v, ts, ok := servedSpeed(t, ctx, negQ, f.s)
	require.True(t, ok, "negative-serve reader still answers S's earlier era")
	assert.InDelta(t, 40.0, v, 1e-9)
	assert.True(t, ts.Equal(before))

	rv, ok := kvSpeed(t, ctx, store, f.r)
	require.True(t, ok)
	assert.True(t, rv.TS.Equal(after), "R's key untouched")
}

// A car hard-deleted from genesis has nothing left to serve: its key stays
// gone, which negative serving answers as "no data".
func TestLatestKV_EraseSubjectGenesisLeavesNoKey(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "erase-genesis")
	f := seedEraseFixture(t, svc, "kvg")
	mat, negQ := newKVEraseMaterializer(t, ctx, svc, store, f)

	dinDeleteRaw(t, db, f.s, nil)
	markErased(t, db, f.s, nil, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	entry, err := store.GetEntry(ctx, f.s)
	require.NoError(t, err)
	assert.Nil(t, entry, "no key for a car with no data left")
	_, _, ok := servedSpeed(t, ctx, negQ, f.s)
	assert.False(t, ok, "negative serving answers no data")
}

// A delete whose refold failed leaves a subject in the lake with no key: the
// hole negative serving must not answer from. EraseSubject revokes coverage
// then, like a failed publish does.
func TestLatestKV_EraseSubjectFailedRefoldRevokesCoverage(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir()) // no materializer: lake.signals_latest is missing
	store := newLatestKVStore(t, "erase-revoke")
	coverage := latestkv.NewCoverageReporter(store, nil, zerolog.Nop())
	pub := app.NewLatestKVPublisher(store, svc.DB(), coverage, zerolog.Nop())

	require.Error(t, pub.EraseSubject(ctx, "did:erc721:137:0xAB:1"), "the refold cannot read the rollup")
	assert.True(t, coverage.FlushDegraded(ctx), "a failed refold marks coverage degraded")
}

// A delete that never happened (here: no time left) leaves the key in place,
// so there is no hole and coverage stays; EraseDue retries the erasure.
func TestLatestKV_EraseSubjectFailedDeleteKeepsCoverage(t *testing.T) {
	svc := newLakeService(t, t.TempDir())
	store := newLatestKVStore(t, "erase-keep")
	coverage := latestkv.NewCoverageReporter(store, nil, zerolog.Nop())
	pub := app.NewLatestKVPublisher(store, svc.DB(), coverage, zerolog.Nop())

	dead, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, pub.EraseSubject(dead, "did:erc721:137:0xAB:1"))
	assert.False(t, coverage.FlushDegraded(context.Background()), "nothing deleted, nothing to revoke")
}
