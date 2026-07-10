package app

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/DIMO-Network/dq/internal/config"
	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/repositories"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/DIMO-Network/dq/pkg/blobcrypt"
	"github.com/DIMO-Network/dq/pkg/eventrepo"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
)

// appLogger returns the process logger installed by main, or a no-op logger
// in tests.
func appLogger() zerolog.Logger {
	if zerolog.DefaultContextLogger != nil {
		return *zerolog.DefaultContextLogger
	}
	return zerolog.Nop()
}

// duckConfigFromSettings maps the app settings into the DuckDB query-engine
// config, reusing the shared S3/bucket settings.
func duckConfigFromSettings(settings *config.Settings) duck.Config {
	bucket := settings.BlobBucket
	return duck.Config{
		DuckDBMemoryLimit:    settings.DuckDBMemoryLimit,
		DuckDBThreads:        settings.DuckDBThreads,
		DuckDBExtensionDir:   settings.DuckDBExtensionDir,
		TempDirectory:        settings.DuckDBTempDirectory,
		MaxConns:             settings.DuckDBMaxConns,
		S3Enabled:            !isLocalBucket(bucket),
		S3AWSRegion:          settings.S3AWSRegion,
		S3AWSAccessKeyID:     settings.S3AWSAccessKeyID,
		S3AWSSecretAccessKey: settings.S3AWSSecretAccessKey,
		S3Endpoint:           settings.LakeS3Endpoint(),
		// DuckLake is the only backend — always attach the catalog.
		DuckLakeEnabled: true,
		CatalogDSN:      settings.DuckLakeCatalogDSN,
		CatalogReadDSN:  settings.DuckLakeCatalogReadDSN,
		DataPath:        settings.DuckLakeDataPath,
		// Only the single-writer materializer writes the lake. The read/query
		// fleet attaches read-only when asked, which also lets it read from a
		// Postgres read replica. Force read-only off for the materializer so the
		// writer can never come up read-only.
		ReadOnly: settings.DuckLakeReadOnly && !settings.MaterializerEnabled,
		// Attach ENCRYPTED to match din. attachDuckLakeSQL only emits it on the
		// writable (materializer) attach, so read-only query pods are unaffected.
		Encrypted: settings.LakeEncryptionEnabled,
		// Load spatial for the ST_* geofence filters. Default on for the query path;
		// the materializer overrides it off (its delta read crashes under spatial's
		// RTree optimizer) — see startDuckLakeMaterializer.
		LoadSpatial: true,
	}
}

// queryDuckConfig is the DuckDB config for the QUERY backend. It is
// duckConfigFromSettings with one materializer-pod adjustment: on a materializer
// release (MATERIALIZER_ENABLED) the query backend is always built but serves no
// traffic (no ingress; the query fleet is a separate release), yet still honors
// DUCKDB_MEMORY_LIMIT — so two same-limit DuckDB instances can co-reside on one pod
// and OOM (finding #7). When DUCKDB_QUERY_MEMORY_LIMIT is set on such a pod, cap this
// idle query instance with it so it plus the decode instance sum under the pod limit;
// the decode instance (startDuckLakeMaterializer) keeps the full DUCKDB_MEMORY_LIMIT.
// On a query pod the override is inert, so the query fleet is unchanged.
func queryDuckConfig(settings *config.Settings) duck.Config {
	cfg := duckConfigFromSettings(settings)
	if settings.MaterializerEnabled && settings.DuckDBQueryMemoryLimit != "" {
		cfg.DuckDBMemoryLimit = settings.DuckDBQueryMemoryLimit
	}
	return cfg
}

// isLocalBucket reports whether the parquet bucket points at the local
// filesystem (file:// URL or absolute path) instead of S3, mirroring how
// duck.Service interprets its Bucket setting.
func isLocalBucket(bucket string) bool {
	return strings.HasPrefix(bucket, "file://") || strings.HasPrefix(bucket, "/")
}

// newQueryBackend builds the DuckLake-backed Repository backend (the only
// backend). It returns the backend, the DuckDB service, and a cleanup function
// (always non-nil). The returned duckSvc is owned by the cleanup — callers must
// not close it themselves.
func newQueryBackend(settings *config.Settings, logger zerolog.Logger) (repositories.QueryService, *duck.Service, func(), error) {
	// DuckLake is the only backend, so the catalog DSN is mandatory. Fail fast and
	// clear at boot rather than attaching an empty catalog and failing opaquely on
	// the first query (the materializer path guards the same setting).
	if settings.DuckLakeCatalogDSN == "" {
		return nil, nil, nil, fmt.Errorf("DUCKLAKE_CATALOG_DSN is empty: the DuckLake catalog is required for the query backend")
	}
	duckSvc, err := duck.NewService(queryDuckConfig(settings))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("couldn't create DuckDB service: %w", err)
	}
	// Reads and segment detection both come from the DuckLake catalog. Return
	// duckSvc so the caller can share it with newEventService.
	queries := duck.NewLakeQueries(duckSvc)
	if settings.SourceFilterLookback != "" {
		lb, err := time.ParseDuration(settings.SourceFilterLookback)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("invalid SOURCE_FILTER_LOOKBACK %q: %w", settings.SourceFilterLookback, err)
		}
		if lb < 0 {
			return nil, nil, nil, fmt.Errorf("invalid SOURCE_FILTER_LOOKBACK %q: must not be negative", settings.SourceFilterLookback)
		}
		queries = queries.WithSourceFilterLookback(lb)
	}
	return repositories.ComposeBackend(queries, duck.NewLakeSegments(duckSvc)), duckSvc, closeDuck(duckSvc, logger), nil
}

// newEventService builds the DuckLake cloudevent fetch backend (lake.raw_events).
// duckSvc is the same catalog-attached service returned by newQueryBackend;
// s3Client must be non-nil.
func newEventService(settings *config.Settings, duckSvc *duck.Service, s3Client *s3.Client, _ zerolog.Logger) (eventrepo.EventService, error) {
	presigner := s3.NewPresignClient(s3Client)
	cipher, err := blobcrypt.NewCipher(settings.BlobEncryptionKey)
	if err != nil {
		return nil, err
	}
	return duck.NewLakeEventService(duckSvc, s3Client, presigner, settings.BlobBucket).WithBlobCipher(cipher), nil
}

func closeDuck(duckSvc *duck.Service, logger zerolog.Logger) func() {
	return func() {
		if err := duckSvc.Close(); err != nil {
			logger.Error().Err(err).Msg("failed to close DuckDB service")
		}
	}
}

// startMaterializer registers the vendor decode modules and starts the
// materializer poll loop in a goroutine. The returned stop function cancels
// the loop and waits for it to exit.
func startMaterializer(settings *config.Settings, logger zerolog.Logger) (func(), error) {
	var pollInterval time.Duration
	if settings.MaterializerPollInterval != "" {
		var err error
		pollInterval, err = time.ParseDuration(settings.MaterializerPollInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid MATERIALIZER_POLL_INTERVAL %q: %w", settings.MaterializerPollInterval, err)
		}
	}

	materializer.RegisterVendorModules(materializer.VendorConfig{
		ChainID:               settings.DIMORegistryChainID,
		VehicleNFTAddress:     common.HexToAddress(settings.VehicleNFTAddress),
		AftermarketNFTAddress: common.HexToAddress(settings.AftermarketNFTAddress),
		SyntheticNFTAddress:   common.HexToAddress(settings.SyntheticNFTAddress),
	})

	// DuckLake is the only backend: the materializer decodes din's raw_events
	// through the shared catalog (no S3 store, no bucket layout). The catalog DSN
	// is the same one the query backend requires, so it is always present in
	// practice; guard it so an enabled materializer fails loudly rather than
	// coming up wired to nothing.
	if settings.DuckLakeCatalogDSN == "" {
		return nil, fmt.Errorf("materializer enabled but DUCKLAKE_CATALOG_DSN is empty: the DuckLake catalog is required")
	}
	return startDuckLakeMaterializer(settings, pollInterval, logger)
}

// startDuckLakeMaterializer wires the materializer to read din's raw_events
// from the shared DuckLake catalog and write the decoded tables there. It
// owns its own DuckDB service (catalog attached) for the lifetime of the
// loop; the query backend opens a separate one.
func startDuckLakeMaterializer(settings *config.Settings, pollInterval time.Duration, logger zerolog.Logger) (func(), error) {
	duckSvc, mat, runner, err := buildDuckLakeMaterializer(settings, pollInterval, logger)
	if err != nil {
		return nil, err
	}

	// rebuildRollup is the opt-in disaster-recovery rebuild (LAKE_REBUILD_ROLLUP_ON_BOOT):
	// the per-batch recompute only touches a batch's subjects, so a dropped/truncated
	// rollup leaves dormant vehicles missing until rebuilt from the full base. It runs
	// in the loop goroutine BEFORE processing (never concurrently with it) — not
	// synchronously at boot — so this O(history) scan can't outlast the liveness probe
	// and CrashLoop the pod; a failure is logged and the loop proceeds (the per-batch
	// recompute still heals active vehicles).
	stop := runMaterializerLoop(runner, mat, settings.LakeRebuildRollupOnBoot, logger)
	return func() {
		stop()
		_ = duckSvc.Close()
	}, nil
}

// buildDuckLakeMaterializer constructs the materializer's DuckDB service, the
// DuckLakeMaterializer (blob store + cipher + temp dir), and the Runner (the decode
// surface) — the shared setup behind both the live decode loop (startDuckLakeMaterializer)
// and the one-shot re-decode tool (RunBackfill, finding #1a). On error it closes the
// service so the caller has nothing to clean up; on success the caller owns duckSvc.
func buildDuckLakeMaterializer(settings *config.Settings, pollInterval time.Duration, logger zerolog.Logger) (*duck.Service, *materializer.DuckLakeMaterializer, *materializer.Runner, error) {
	// Sharding is not honored on the DuckLake path — readDelta reads the whole
	// raw_events delta and the single global ingest_progress cursor makes exactly
	// one logical processor (extra replicas just lose the cursor CAS and roll
	// back). Refuse the config rather than silently ignore it: run the
	// materializer as a single replicaCount=1 release (SR review #8).
	if settings.MaterializerShardCount > 1 {
		return nil, nil, nil, fmt.Errorf(
			"MATERIALIZER_SHARD_COUNT=%d is not supported on the DuckLake path: the global ingest_progress cursor allows only one materializer; run a single replicaCount=1 release",
			settings.MaterializerShardCount)
	}
	cfg := duckConfigFromSettings(settings)
	// duckConfigFromSettings already sets DuckLakeEnabled. The materializer reads the
	// DuckLake delta (ducklake_table_changes); spatial's RTreeIndexScanOptimizer
	// crashes the planner on that read, so never load it here.
	cfg.LoadSpatial = false
	cfg.MetricsPoolLabel = "materializer" // separate dq_db_pool_* series from the query pool (H4)
	duckSvc, err := duck.NewService(cfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("creating DuckLake service: %w", err)
	}
	mat, err := materializer.NewDuckLakeMaterializer(context.Background(), duckSvc.DB(), logger)
	if err != nil {
		_ = duckSvc.Close()
		return nil, nil, nil, fmt.Errorf("creating DuckLake materializer: %w", err)
	}
	// Resolve externalized blob payloads from the same bucket the fetch path
	// presigns/downloads (settings.BlobBucket): din writes payloads larger
	// than the inline threshold to a blob and leaves only the key on the row.
	blobCipher, err := blobcrypt.NewCipher(settings.BlobEncryptionKey)
	if err != nil {
		_ = duckSvc.Close()
		return nil, nil, nil, fmt.Errorf("blob cipher: %w", err)
	}
	mat = mat.WithBlobStore(s3ClientFromSettings(settings), settings.BlobBucket).
		WithBlobCipher(blobCipher).
		WithTempDir(settings.DuckDBTempDirectory) // stage batch parquet on the sized spill volume, not the root fs

	var decodedRetention time.Duration
	if settings.LakeDecodedRetention != "" {
		decodedRetention, err = time.ParseDuration(settings.LakeDecodedRetention)
		if err != nil {
			_ = duckSvc.Close()
			return nil, nil, nil, fmt.Errorf("invalid LAKE_DECODED_RETENTION %q: %w", settings.LakeDecodedRetention, err)
		}
	}
	var rollupInterval time.Duration
	if settings.MaterializerRollupInterval != "" {
		rollupInterval, err = time.ParseDuration(settings.MaterializerRollupInterval)
		if err != nil {
			_ = duckSvc.Close()
			return nil, nil, nil, fmt.Errorf("invalid MATERIALIZER_ROLLUP_INTERVAL %q: %w", settings.MaterializerRollupInterval, err)
		}
	}
	runner := materializer.New(materializer.Config{
		PollInterval:      pollInterval,
		RollupInterval:    rollupInterval,
		ChainID:           settings.DIMORegistryChainID,
		VehicleNFTAddress: common.HexToAddress(settings.VehicleNFTAddress),
		Workers:           settings.MaterializerWorkers,
		DecodedRetention:  decodedRetention,
		BackfillMode:      settings.MaterializerBackfillMode,
	}, logger).WithDuckLake(mat)
	return duckSvc, mat, runner, nil
}

// RunBackfill re-decodes raw_events in [from, to) into the decoded lake tables and
// exits — the operator-run repair for a range the decode loop permanently skipped on
// cursor expiry (finding #1a; alerted by DQMaterializerCursorReset). It is idempotent
// (the same cloud_event_id anti-join), so it is safe to re-run and safe to run while
// the live materializer is up. It registers the vendor decode modules, decodes the
// range, then flushes both rollups so latest/summary reflect the backfilled rows.
func RunBackfill(settings config.Settings, from, to time.Time, logger zerolog.Logger) error {
	if settings.DuckLakeCatalogDSN == "" {
		return fmt.Errorf("DUCKLAKE_CATALOG_DSN is empty: the DuckLake catalog is required for backfill")
	}
	materializer.RegisterVendorModules(materializer.VendorConfig{
		ChainID:               settings.DIMORegistryChainID,
		VehicleNFTAddress:     common.HexToAddress(settings.VehicleNFTAddress),
		AftermarketNFTAddress: common.HexToAddress(settings.AftermarketNFTAddress),
		SyntheticNFTAddress:   common.HexToAddress(settings.SyntheticNFTAddress),
	})
	duckSvc, mat, runner, err := buildDuckLakeMaterializer(&settings, 0, logger)
	if err != nil {
		return err
	}
	defer func() { _ = duckSvc.Close() }()

	ctx := context.Background()
	logger.Info().Time("from", from).Time("to", to).Msg("backfill: re-decoding raw_events range")
	n, err := mat.BackfillTimeRange(ctx, runner, from, to)
	if err != nil {
		return fmt.Errorf("backfill decode: %w", err)
	}
	// Refresh the rollups for the subjects the backfill touched (dirtied above).
	if ferr := runner.FlushRollup(ctx); ferr != nil {
		logger.Error().Err(ferr).Msg("backfill: signals_latest flush failed; rerun with LAKE_REBUILD_ROLLUP_ON_BOOT if latest/summary looks stale")
	}
	if ferr := runner.FlushEventRollup(ctx); ferr != nil {
		logger.Error().Err(ferr).Msg("backfill: events_latest flush failed; rerun with LAKE_REBUILD_ROLLUP_ON_BOOT if event summaries look stale")
	}
	logger.Info().Int("raw_events", n).Msg("backfill complete")
	return nil
}

// runMaterializerLoop runs runner.Run in a goroutine and returns a stop
// function that cancels it and waits for exit.
func runMaterializerLoop(runner *materializer.Runner, mat *materializer.DuckLakeMaterializer, rebuildRollup bool, logger zerolog.Logger) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if rebuildRollup {
			logger.Info().Msg("LAKE_REBUILD_ROLLUP_ON_BOOT set: rebuilding signals_latest + events_latest from full base (may take a while on deep history)")
			// One outer rebuild span across BOTH rebuilds (R3 #20): each Recompute*
			// self-wraps too (reentrant), but without the outer span the gauge dips
			// to 0 between them and a scrape landing on the dip would reset the
			// DQMaterializerRebuildLong `for:` timer.
			_ = materializer.TrackRollupRebuild(func() error {
				if err := mat.RecomputeRollup(ctx); err != nil {
					// Non-fatal: log and proceed — crashing here would CrashLoop the
					// pod; the per-batch recompute still heals active vehicles.
					logger.Error().Err(err).Msg("signals_latest rebuild failed; continuing with the normal loop")
				} else {
					logger.Info().Msg("signals_latest rebuild complete")
				}
				// Rebuild the events rollup too (finding #5a); independent of the signals
				// rebuild so one failing doesn't skip the other.
				if err := mat.RecomputeEventRollup(ctx); err != nil {
					logger.Error().Err(err).Msg("events_latest rebuild failed; continuing with the normal loop")
				} else {
					logger.Info().Msg("events_latest rebuild complete")
				}
				return nil
			})
		}
		if err := runner.Run(ctx); err != nil {
			// Run returns an error only when the decode loop is durably broken (the
			// consecutive-failure backstop tripped) — never on graceful shutdown, which
			// returns nil. Exit so K8s restarts this dedicated materializer pod and
			// re-attaches the catalog, rather than leaving it Ready-but-not-decoding.
			logger.Fatal().Err(err).Msg("materializer durably failed; exiting to restart the pod")
		}
	}()
	logger.Info().Msg("materializer started")
	return func() {
		cancel()
		<-done
	}
}
