// latest_kv_read_test.go covers phase 2 of the signals-latest cache: the
// query-side read modes. Serve mode must return exactly what the rollup path
// returns (same decode pipeline feeding both), fall back on a cache miss, and
// bypass the cache for source-filtered queries; shadow mode must leave the
// served result untouched.
package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/app"
	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func latestArgsFor(names ...string) *model.LatestSignalsArgs {
	a := &model.LatestSignalsArgs{SignalNames: map[string]struct{}{}, LocationSignalNames: map[string]struct{}{}, IncludeLastSeen: true}
	for _, n := range names {
		a.SignalNames[n] = struct{}{}
	}
	return a
}

func TestLatestKV_ServeMatchesRollupAndFallsBack(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "read-serve")
	subject := fmt.Sprintf("did:erc721:137:%s:21", vehicleNFT.Hex())
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)
	t1, t2 := day.Add(time.Hour), day.Add(2*time.Hour)

	seedRawStatus(t, db, "kvr-1", subject, t1, speedAt(t1, 40))
	seedRawStatus(t, db, "kvr-2", subject, t2, speedAt(t2, 65))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Equal(t, 2, drainRunner(t, ctx, runner))
	refreshRollup(t, ctx, mat, day.AddDate(0, 0, 1))

	rollupQ := duck.NewLakeQueries(svc)
	serveQ := duck.NewLakeQueries(svc).WithLatestKV(store, duck.KVReadServe, zerolog.Nop())

	// Serve mode returns exactly what the rollup path returns.
	want, err := rollupQ.GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	got, err := serveQ.GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	require.Len(t, got, len(want), "same row count as the rollup path")
	for i := range want {
		assert.Equal(t, want[i].Data.Name, got[i].Data.Name)
		assert.Equal(t, want[i].Data.Timestamp, got[i].Data.Timestamp, want[i].Data.Name)
		assert.Equal(t, want[i].Data.ValueNumber, got[i].Data.ValueNumber, want[i].Data.Name)
		assert.Equal(t, want[i].Data.ValueLocation, got[i].Data.ValueLocation, want[i].Data.Name)
	}

	// A subject the cache has never seen falls back to the rollup path and
	// still answers (the virtual lastSeen row at epoch, exactly like rollup).
	missing := fmt.Sprintf("did:erc721:137:%s:404", vehicleNFT.Hex())
	fromKV, err := serveQ.GetLatestSignals(ctx, missing, latestArgsFor("speed"))
	require.NoError(t, err)
	fromRollup, err := rollupQ.GetLatestSignals(ctx, missing, latestArgsFor("speed"))
	require.NoError(t, err)
	assert.Equal(t, len(fromRollup), len(fromKV), "cache miss must serve the rollup answer")

	// Source-filtered queries bypass the cache (it folds sources), landing on
	// the deduped scan exactly as before.
	src := "0xConnLicense"
	filtered := latestArgsFor("speed")
	filtered.Filter = &model.SignalFilter{Source: &src}
	scan, err := serveQ.GetLatestSignals(ctx, subject, filtered)
	require.NoError(t, err)
	var speed float64
	for _, s := range scan {
		if s.Data.Name == "speed" {
			speed = s.Data.ValueNumber
		}
	}
	assert.Equal(t, 65.0, speed, "source filter served from the lake scan")
}

func TestLatestKV_ShadowServesRollupResult(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "read-shadow")
	subject := fmt.Sprintf("did:erc721:137:%s:22", vehicleNFT.Hex())
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)
	t1 := day.Add(time.Hour)

	seedRawStatus(t, db, "kvs-1", subject, t1, speedAt(t1, 40))
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Equal(t, 1, drainRunner(t, ctx, runner))
	refreshRollup(t, ctx, mat, day.AddDate(0, 0, 1))

	shadowQ := duck.NewLakeQueries(svc).WithLatestKV(store, duck.KVReadShadow, zerolog.Nop())
	got, err := shadowQ.GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	var found *vss.Signal
	for _, s := range got {
		if s.Data.Name == "speed" {
			found = s
		}
	}
	require.NotNil(t, found, "shadow mode serves the rollup result")
	assert.Equal(t, 40.0, found.Data.ValueNumber)
}

// TestLatestKV_FallbackTimeIsCharged pins the fix for a hole in the read-latency
// histogram: path="kv" was observed only on a cache HIT, and the rollup timer
// starts after the KV attempt, so a read that consulted the cache and did not get
// an answer had its cache time charged to nothing at all. The failure mode that
// hides is the one that matters — a NATS stall burning up to kvReadTimeout (1.5s)
// before the fallback even begins would leave the panel showing a healthy
// sub-millisecond kv path and a normal rollup, with the seconds the user actually
// waited invisible. A miss must now land under path="kv_fallback".
func TestLatestKV_FallbackTimeIsCharged(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "read-fallback")

	// One decoded event so the rollup table the fallback lands on exists.
	seeded := fmt.Sprintf("did:erc721:137:%s:22", vehicleNFT.Hex())
	ts := time.Now().UTC().AddDate(0, 0, -1).Truncate(time.Hour)
	seedRawStatus(t, db, "kvf-1", seeded, ts, speedAt(ts, 55))
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Equal(t, 1, drainRunner(t, ctx, runner))

	serveQ := duck.NewLakeQueries(svc).WithLatestKV(store, duck.KVReadServe, zerolog.Nop())

	before := latestQueryCount(t, "kv_fallback")

	// A subject the cache has never seen: the KV read runs, misses, and the query
	// is answered from the rollup path.
	missing := fmt.Sprintf("did:erc721:137:%s:909", vehicleNFT.Hex())
	_, err = serveQ.GetLatestSignals(ctx, missing, latestArgsFor("speed"))
	require.NoError(t, err)

	assert.Equal(t, before+1, latestQueryCount(t, "kv_fallback"),
		"the non-serving cache read must be timed under kv_fallback, not dropped on the floor")
}

// latestQueryCount reads the observation count of
// dq_lake_latest_query_seconds{path=<path>,op="signalsLatest"}.
func latestQueryCount(t *testing.T, path string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != "dq_lake_latest_query_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			var gotPath, gotOp string
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "path":
					gotPath = l.GetValue()
				case "op":
					gotOp = l.GetValue()
				}
			}
			if gotPath == path && gotOp == "signalsLatest" {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0 // series not created yet — no observations
}
