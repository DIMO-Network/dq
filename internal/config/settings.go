// Package config holds application configuration settings.
package config

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
)

// Settings contains the application config.
type Settings struct {
	LogLevel           string `yaml:"LOG_LEVEL"`
	Port               int    `yaml:"PORT"`
	GRPCPort           int    `yaml:"GRPC_PORT"`
	MonPort            int    `yaml:"MON_PORT"`
	EnablePprof        bool   `yaml:"ENABLE_PPROF"`
	MaxRequestDuration string `yaml:"MAX_REQUEST_DURATION"`
	// MaxConcurrentPerSubject bounds in-flight HTTP requests per authenticated JWT
	// subject so one caller can't pin the whole DuckDB pool and starve co-tenants on
	// a replica. 0 (default) disables it — opt-in, since the right ceiling depends on
	// the pool size + real query mix. A rejected request gets 429.
	MaxConcurrentPerSubject int `yaml:"MAX_CONCURRENT_REQUESTS_PER_SUBJECT"`
	// MaxConcurrentRequests bounds TOTAL in-flight requests per process (HTTP +
	// gRPC), the admission control in front of the small DuckDB pool: excess
	// requests are shed fast (429 / RESOURCE_EXHAUSTED) instead of queueing
	// unboundedly behind slow queries (H11). Size to a small multiple of
	// DUCKDB_MAX_CONNS. 0 (default) disables it.
	MaxConcurrentRequests     int    `yaml:"MAX_CONCURRENT_REQUESTS"`
	TokenExchangeJWTKeySetURL string `yaml:"TOKEN_EXCHANGE_JWK_KEY_SET_URL"`
	TokenExchangeIssuer       string `yaml:"TOKEN_EXCHANGE_ISSUER_URL"`
	// TokenAudience is the aud an access token must carry to be accepted here.
	// Empty means "dq", which is what dauth's /exchange mints by default.
	TokenAudience string `yaml:"TOKEN_AUDIENCE"`
	// PublicBaseURL is the origin clients address dq at (e.g.
	// https://dq.dimo.zone), used to check the DPoP proof's htu when dq sits
	// behind a proxy. Empty uses the request's own scheme and host.
	PublicBaseURL string `yaml:"PUBLIC_BASE_URL"`
	// CORSAllowedOrigins are the browser origins allowed to call /query
	// (comma-separated, e.g. "https://login.dev.dimo.org,http://localhost:3000"),
	// each exactly as a browser sends Origin. dq answers their preflights itself
	// and lets them read its responses. Empty sends no CORS headers, leaving
	// CORS to whatever sits in front of dq, as before.
	CORSAllowedOrigins string `yaml:"CORS_ALLOWED_ORIGINS"`
	// FetchGRPCRequireJWT makes a valid DIMO JWT mandatory on the fetch gRPC port.
	// The interceptor always rejects an *invalid* token; this flag controls
	// whether a *missing* one is rejected too. Default false eases rollout (admit
	// callers until they send a token); set true once callers are updated. Pair
	// with the NetworkPolicy — the fetch RPCs return any subject's raw data.
	FetchGRPCRequireJWT bool `yaml:"FETCH_GRPC_REQUIRE_JWT"`
	// DirectoryURL is the did-directory dq reads vehicles' control state from
	// (GET /:did/control), to refuse a token whose grant era the vehicle has
	// left: 401 token_stale after a sale, a revoke-since or a tombstone. Each
	// vehicle's state is cached for 5 seconds. Empty disables the check.
	DirectoryURL string `yaml:"DIRECTORY_URL"`
	// RequireGrantEra refuses (token_stale) a grant that carries no era, except
	// a deleted car's history (internal/era, rules 1 and 3; counted in
	// dq_token_closed_era_total). Default false while tokens minted before
	// dauth stamped eras are still live; turn it on 2 hours after the last
	// dauth replica that stamps eras ships, once dq_token_era_missing_total
	// stays at zero.
	RequireGrantEra bool `yaml:"REQUIRE_GRANT_ERA"`
	// BlobBucket is the S3 bucket holding externalized cloudevent payloads (large
	// blobs din writes); dq presigns/downloads from it. Same bucket as din's
	// BLOB_BUCKET (the lake parquet lives separately at DUCKLAKE_DATA_PATH).
	BlobBucket string `yaml:"BLOB_BUCKET"`
	// BlobEncryptionKey is a base64-encoded 32-byte key. When set, dq decrypts
	// blob payloads din sealed before upload (AES-256-GCM). MUST equal din's
	// BLOB_ENCRYPTION_KEY or blob reads fail. Empty: blobs are read as-is (legacy
	// plaintext blobs are passed through whether or not a key is set).
	BlobEncryptionKey    string `yaml:"BLOB_ENCRYPTION_KEY"`
	S3AWSRegion          string `yaml:"S3_AWS_REGION"`
	S3AWSAccessKeyID     string `yaml:"S3_AWS_ACCESS_KEY_ID"`
	S3AWSSecretAccessKey string `yaml:"S3_AWS_SECRET_ACCESS_KEY"`
	// S3Endpoint is a custom endpoint (full URL, e.g. "http://minio:9000") for the
	// aws-sdk S3 client that handles blob presign/download and the materializer blob
	// GET. Empty uses AWS's default region-based resolution. Set it (path-style is
	// forced) to point the blob path at MinIO/GCS. The DuckDB lake path
	// (LakeS3Endpoint) falls back to this, so a single S3_ENDPOINT configures both
	// paths against the same store — only set DUCKDB_S3_ENDPOINT when the lake store
	// differs from the blob store.
	S3Endpoint string `yaml:"S3_ENDPOINT"`
	// DuckLakeCatalogDSN is the shared DuckLake catalog (Postgres DSN in
	// prod, a catalog file path for single-node). Required for the query fleet
	// and when the DuckLake materializer is enabled.
	DuckLakeCatalogDSN string `yaml:"DUCKLAKE_CATALOG_DSN"`
	// DuckLakeDataPath is where DuckLake parquet data files live (s3:// or
	// a local dir). Must match din's LAKE_DATA_PATH.
	DuckLakeDataPath string `yaml:"DUCKLAKE_DATA_PATH"`
	// DuckLakeVersion is the DuckLake catalog format version requested on ATTACH:
	// "1.0" or "1.1" (Validate refuses anything else). Empty means
	// duck.DefaultDuckLakeVersion ("1.0"). The catalog is shared with din, so din
	// must stay able to attach it: din on DuckDB 1.5 attaches only 1.0 catalogs.
	// Change it only together with a catalog migration that din moves to as well.
	DuckLakeVersion string `yaml:"DUCKLAKE_VERSION"`
	// LakeEncryptionEnabled makes the materializer attach the DuckLake catalog
	// ENCRYPTED so the decoded tables it writes are encrypted at rest, matching
	// din. Read-only query pods don't pass it (an existing encrypted catalog reads
	// transparently); only the writer needs it, so it also can't create a plaintext
	// catalog din would then reject. Must agree with din's LAKE_ENCRYPTION_ENABLED.
	LakeEncryptionEnabled bool `yaml:"LAKE_ENCRYPTION_ENABLED"`
	// DuckLakeReadOnly attaches the DuckLake catalog read-only. Set it on the
	// read/query fleet (which never writes the lake — only the single-writer
	// materializer does) so the reader fleet can sit on a Postgres read replica
	// and never opens the primary catalog read-write. Forced off when
	// MaterializerEnabled so the writer can never come up read-only.
	DuckLakeReadOnly bool `yaml:"DUCKLAKE_READ_ONLY"`
	// DuckLakeCatalogReadDSN is an optional Postgres read-replica DSN for the
	// read-only reader role. Empty reads the primary DuckLakeCatalogDSN.
	DuckLakeCatalogReadDSN string `yaml:"DUCKLAKE_CATALOG_READ_DSN"`
	// DuckDB parse-on-read query engine (maps into duck.Config).
	DuckDBMemoryLimit string `yaml:"DUCKDB_MEMORY_LIMIT"`
	// DuckDBQueryMemoryLimit, when set, overrides DuckDBMemoryLimit for the QUERY
	// DuckDB instance ONLY ON A MATERIALIZER POD (MATERIALIZER_ENABLED). The
	// materializer release serves no query traffic (no ingress; the query fleet is a
	// separate release), so its always-constructed query backend is idle — but it
	// still honors DUCKDB_MEMORY_LIMIT, so two 6GiB DuckDB instances can co-reside on
	// an 8Gi pod and OOM (finding #7). Lowering just the idle query instance makes the
	// two limits sum under the pod limit while the decode instance keeps its full
	// budget. Ignored on a query pod (MATERIALIZER_ENABLED=false).
	DuckDBQueryMemoryLimit string `yaml:"DUCKDB_QUERY_MEMORY_LIMIT"`
	DuckDBThreads          int    `yaml:"DUCKDB_THREADS"`
	DuckDBExtensionDir     string `yaml:"DUCKDB_EXTENSION_DIR"`
	DuckDBTempDirectory    string `yaml:"DUCKDB_TEMP_DIRECTORY"`
	DuckDBMaxConns         int    `yaml:"DUCKDB_MAX_CONNS"`
	// DuckDBProfileReads turns on DuckDB per-query profiling for lake reads,
	// which backs dq_lake_rows_scanned / dq_lake_files_read. It pins a pooled
	// connection for each read's lifetime, so it is an investigation switch to
	// flip for a window rather than steady-state instrumentation. Default off.
	DuckDBProfileReads bool `yaml:"DUCKDB_PROFILE_READS"`
	// DuckDBSlowReadThreshold is a Go duration above which a lake read logs a
	// slow-read line (op, duration, rows returned, statement shape). Empty uses
	// duck.DefaultSlowReadThreshold; a negative value disables the log.
	DuckDBSlowReadThreshold string `yaml:"DUCKDB_SLOW_READ_THRESHOLD"`
	// DuckDBS3Endpoint overrides the S3 endpoint DuckDB's httpfs uses for the lake
	// data path (DUCKLAKE_DATA_PATH). Empty falls back to S3Endpoint (see
	// LakeS3Endpoint) — set it only when the lake store differs from the blob store.
	DuckDBS3Endpoint string `yaml:"DUCKDB_S3_ENDPOINT"`
	// SourceFilterLookback floors the source-filtered latest/summary fallback
	// scans (scale review R3 #9): source-filtered metadata endpoints reflect
	// the trailing window instead of full history. Go duration string — day
	// units are NOT accepted, write hours (90d = "2160h"); empty applies
	// duck.DefaultSourceFilterLookback (90 days), "0" disables the floor.
	SourceFilterLookback string `yaml:"SOURCE_FILTER_LOOKBACK"`
	// Materializer (post-fact decode loop: din raw_events -> decoded lake tables).
	MaterializerEnabled      bool   `yaml:"MATERIALIZER_ENABLED"`
	MaterializerPollInterval string `yaml:"MATERIALIZER_POLL_INTERVAL"`
	MaterializerWorkers      int    `yaml:"MATERIALIZER_WORKERS"`
	// MaterializerRollupInterval is a Go duration bounding how often the
	// signals_latest flush runs during a continuous drain (B2/M6). Empty
	// defaults to the poll interval; raise it (e.g. "60s") to batch more
	// subjects per flush and mint fewer catalog snapshots at the cost of
	// staler latest/summary reads during a backlog.
	MaterializerRollupInterval string `yaml:"MATERIALIZER_ROLLUP_INTERVAL"`
	// MaterializerRawTypesInterval is a Go duration: how often the materializer
	// fully rebuilds lake.raw_types_latest, the rollup that serves
	// availableCloudEventTypes (dq#40). Each rebuild is one whole-table pass over
	// lake.raw_events (~4.5 s), so the interval trades S3 scan traffic against
	// type-summary staleness. Empty uses the default (15m). Materializer-only.
	MaterializerRawTypesInterval string `yaml:"MATERIALIZER_RAW_TYPES_INTERVAL"`
	// MaterializerBackfillMode tunes the writer for a large one-time catch-up
	// (initial historical load, long downtime): it skips the cross-batch dedup
	// anti-join and flushes signals_latest once on catch-up instead of mid-drain.
	// Default false (steady state). Set it for the initial backfill, then unset.
	MaterializerBackfillMode bool `yaml:"MATERIALIZER_BACKFILL_MODE"`
	// MaterializerMaxSnapshotSpan overrides how many raw snapshots one
	// materializer pass drains (materializer.defaultMaxSnapshotSpan, 16, when
	// unset or non-positive). Pass cost is dominated by per-pass fixed work
	// (the rollup upkeep rescans the day's partition), so a bigger span raises
	// backlog drain rate almost linearly — the lever for business-hours peaks
	// that outrun the default. The bound exists for memory: worst case one
	// span holds span × 128MiB (din's max bundle flush) of inline payload, so
	// size it against the pod's memory limit (32 ≈ 4GiB worst case, defensible
	// under a 6Gi limit; higher is not). Unbounded is deliberately not
	// reachable from config.
	MaterializerMaxSnapshotSpan int `yaml:"MATERIALIZER_MAX_SNAPSHOT_SPAN"`
	// MaterializerDailyRollupMode gates the daily signals_latest refresh (dq#55):
	// "on" (the default, also for empty) — the once-daily watermarked refresh is
	// THE maintainer of lake.signals_latest (the per-pass fold was removed in
	// step 5); "off" disables the refresh entirely and leaves the rollup
	// UNMAINTAINED — tests/one-off ops only, warned at boot. The retired
	// "shadow" value is now invalid: shadow-era configs must move to "on" (a
	// leftover lake.signals_latest_daily table is promoted automatically at
	// first boot). Pair "on" with LAKE_ROLLUP_DAILY_SERVING=true on the query
	// fleet. Materializer-only.
	MaterializerDailyRollupMode string `yaml:"MATERIALIZER_DAILY_ROLLUP_MODE"`
	// MaterializerDailyRollupDelay is a Go duration: how long after the
	// UTC-midnight partition rollover the daily refresh waits before folding the
	// settled partition (cursor settle + straggler margin; the default 3h30m
	// lands in the traffic trough). Empty uses the default.
	MaterializerDailyRollupDelay string `yaml:"MATERIALIZER_DAILY_ROLLUP_DELAY"`
	// LakeDecodedRetention is a Go duration (e.g. "8760h"); decoded rows older
	// than this are pruned from lake.signals/events (CHD-38). Empty disables it.
	LakeDecodedRetention string `yaml:"LAKE_DECODED_RETENTION"`
	// LakeRebuildRollupOnBoot, when true, rebuilds lake.signals_latest from the
	// full base on materializer startup before the normal loop (RecomputeRollup) —
	// the disaster-recovery path for a dropped/truncated rollup. Default false:
	// it is O(history) and unnecessary in steady state. Set it for one boot to
	// repair, then unset.
	LakeRebuildRollupOnBoot bool `yaml:"LAKE_REBUILD_ROLLUP_ON_BOOT"`
	// NATSURL is the NATS server the signals-latest KV cache lives on (the
	// cluster's JetStream, e.g. nats://nats-<env>:4222). Required when
	// LatestKVWriteEnabled; unused otherwise — dq has no other NATS coupling.
	NATSURL string `yaml:"NATS_URL"`
	// LatestKVWriteEnabled makes the materializer fold every decoded signal
	// batch into the NATS KV signals-latest bucket (internal/latestkv) — the
	// phase-1 write side of serving signalsLatest off DuckLake. Best-effort: a
	// NATS outage degrades to a staler cache (readers fall back to the rollup),
	// never blocks decode. Materializer-only; the query fleet ignores it.
	LatestKVWriteEnabled bool `yaml:"LATEST_KV_WRITE_ENABLED"`
	// LatestKVBucket overrides the KV bucket name (default latestkv.DefaultBucket,
	// "signals-latest"). Writer and reader must agree.
	LatestKVBucket string `yaml:"LATEST_KV_BUCKET"`
	// LatestKVReadMode is the query fleet's use of the signals-latest cache
	// (phase 2): "off" (default) ignores it; "shadow" serves from the rollup as
	// before while comparing against the cache (dq_lake_latest_kv_shadow_total —
	// the dark launch); "serve" answers from the cache with rollup fallback on
	// any miss/error. Requires NATS_URL when not off. Meaningless on the
	// materializer release.
	LatestKVReadMode string `yaml:"LATEST_KV_READ_MODE"`
	// LatestKVNegative is the query fleet's use of a cache MISS (dq#42): "off"
	// (default) falls back to the rollup as before; "shadow" still falls back but
	// counts what answering "no data" from the miss WOULD have gotten wrong
	// (dq_lake_latest_kv_false_negative_total — must be zero before serve);
	// "serve" answers a miss directly, skipping the ~795ms rollup read that
	// returns nothing. Requires LATEST_KV_READ_MODE=serve, and only takes effect
	// while the materializer's coverage assertion is live
	// (LATEST_KV_COVERAGE; internal/latestkv/coverage.go).
	LatestKVNegative string `yaml:"LATEST_KV_NEGATIVE"`
	// LatestKVCoverage makes the materializer assert that the bucket mirrors
	// lake.signals_latest completely — the writer half of dq#42, without which
	// LATEST_KV_NEGATIVE does nothing. Costs one small heartbeat write every
	// CoverageHeartbeatInterval, plus a full rollup→KV reconcile at boot when
	// the previous writer did not shut down cleanly. Materializer-only.
	LatestKVCoverage bool `yaml:"LATEST_KV_COVERAGE"`
	// LatestKVReadModeExtended extends KV serving to allLatest and
	// availableSignals (dq#55 step 3), with the same off/shadow/serve ladder as
	// LATEST_KV_READ_MODE but gated independently so the new paths dark-launch
	// without touching signalsLatest serving. Requires LATEST_KV_READ_MODE to
	// not be off (the store connection rides on it). Query-fleet only.
	LatestKVReadModeExtended string `yaml:"LATEST_KV_READ_MODE_EXTENDED"`
	// LakeRollupDailyServing marks lake.signals_latest as maintained by the
	// DAILY watermarked refresh: summaries then serve the exact (rollup ∪
	// signals-since-watermark) union instead of the plain rollup read. With the
	// per-pass fold removed (dq#55 step 5) the daily refresh is the rollup's
	// only maintainer, so this belongs true on the query fleet whenever the
	// materializer runs the default MATERIALIZER_DAILY_ROLLUP_MODE=on — a plain
	// rollup read under-counts the post-watermark tail. Query-fleet only;
	// default false only so a mode=off test/ops setup isn't unioned twice.
	LakeRollupDailyServing bool `yaml:"LAKE_ROLLUP_DAILY_SERVING"`
	// LatestKVForceBootstrap re-runs the lake.signals_latest → KV bootstrap on
	// boot even though the completion marker is present — the repair for a
	// sustained publish outage (entries otherwise heal only per-subject as new
	// readings arrive). One boot, then unset, like LAKE_REBUILD_ROLLUP_ON_BOOT.
	LatestKVForceBootstrap bool `yaml:"LATEST_KV_FORCE_BOOTSTRAP"`
	// MaterializerShardCount is read only to REJECT sharding: the DuckLake path's
	// single global ingest_progress cursor allows exactly one materializer, so a
	// value > 1 is refused (run a single replicaCount=1 release). See
	// startDuckLakeMaterializer.
	MaterializerShardCount int `yaml:"MATERIALIZER_SHARD_COUNT"`
	// DIMO registry chain settings for vendor module DID construction.
	DIMORegistryChainID   uint64 `yaml:"DIMO_REGISTRY_CHAIN_ID"`
	VehicleNFTAddress     string `yaml:"VEHICLE_NFT_ADDRESS"`
	AftermarketNFTAddress string `yaml:"AFTERMARKET_NFT_ADDRESS"`
	SyntheticNFTAddress   string `yaml:"SYNTHETIC_NFT_ADDRESS"`
}

// Audience is the access token audience dq checks: TOKEN_AUDIENCE, or "dq".
func (s *Settings) Audience() string {
	if s.TokenAudience != "" {
		return s.TokenAudience
	}
	return "dq"
}

// CORSOrigins splits CORS_ALLOWED_ORIGINS into its origins, dropping blanks.
func (s *Settings) CORSOrigins() []string {
	var out []string
	for o := range strings.SplitSeq(s.CORSAllowedOrigins, ",") {
		if o = strings.TrimSpace(o); o != "" {
			out = append(out, o)
		}
	}
	return out
}

// isOrigin reports whether o is an origin as a browser sends it:
// lowercase scheme://host[:port], with no path, query, trailing slash or
// wildcard. The CORS check compares Origin to the list exactly, so anything
// else would silently never match.
func isOrigin(o string) bool {
	u, err := url.Parse(o)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return false
	}
	return o == u.Scheme+"://"+u.Host && o == strings.ToLower(o) && !strings.Contains(o, "*")
}

// LakeS3Endpoint is the S3 endpoint DuckDB's httpfs uses for the DuckLake data
// path (DUCKLAKE_DATA_PATH). It prefers the explicit DUCKDB_S3_ENDPOINT but
// falls back to S3Endpoint so a single S3_ENDPOINT configures both the aws-sdk
// blob path and the DuckDB lake path against the same store — the common case
// (both point at the same GCS S3-interop bucket or MinIO). Without this fallback
// a deploy that sets only S3_ENDPOINT leaves the lake secret with no ENDPOINT, so
// DuckDB resolves the AWS default host (s3.<region>.amazonaws.com) and the
// materializer's lake reads fail with "Could not resolve hostname".
func (s *Settings) LakeS3Endpoint() string {
	if s.DuckDBS3Endpoint != "" {
		return s.DuckDBS3Endpoint
	}
	return s.S3Endpoint
}

// Validate checks the boot-critical numeric settings. The shared env loader swallows
// per-field parse errors and silently leaves the field zero (e.g. DUCKDB_THREADS=four or
// MATERIALIZER_ENABLED=ture), so a malformed value never fails LoadConfig — these checks
// turn the dangerous ones into a loud boot failure. A zero port binds ":0" and black-holes
// traffic; a zero chain id decodes every vehicle DID wrong.
func (s *Settings) Validate() error {
	for name, port := range map[string]int{"PORT": s.Port, "GRPC_PORT": s.GRPCPort, "MON_PORT": s.MonPort} {
		if port <= 0 {
			return fmt.Errorf("%s must be > 0, got %d (missing or malformed env?)", name, port)
		}
	}
	if s.DIMORegistryChainID == 0 {
		return fmt.Errorf("DIMO_REGISTRY_CHAIN_ID must be non-zero (missing or malformed env?)")
	}
	if s.BlobEncryptionKey != "" {
		// Fail fast on a malformed key rather than 500ing on the first blob read.
		// Must be base64 of exactly 32 bytes (AES-256) and match din's key.
		if key, err := base64.StdEncoding.DecodeString(s.BlobEncryptionKey); err != nil || len(key) != 32 {
			return fmt.Errorf("BLOB_ENCRYPTION_KEY must be base64 of exactly 32 bytes (AES-256)")
		}
	}
	for _, o := range s.CORSOrigins() {
		if !isOrigin(o) {
			return fmt.Errorf("CORS_ALLOWED_ORIGINS entries must be lowercase scheme://host[:port] with no path, trailing slash or wildcard, as a browser sends Origin; got %q", o)
		}
	}
	switch s.DuckLakeVersion {
	case "", "1.0", "1.1":
	default:
		// DuckLake would refuse it at ATTACH anyway, but as a bootstrap crash-loop.
		return fmt.Errorf(`DUCKLAKE_VERSION must be "1.0" or "1.1" (empty means "1.0"), got %q; it is the shared catalog's format version, changed only together with a catalog migration din moves to as well (see duck.DefaultDuckLakeVersion)`, s.DuckLakeVersion)
	}
	return nil
}
