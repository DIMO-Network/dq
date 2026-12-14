# dq (DIMO Query)

This is the result of a merger of two services: [Telemetry](https://github.com/DIMO-Network/telemetry-api) and [Fetch](https://github.com/DIMO-Network/fetch-api).

## Authentication

This service accepts the access tokens dauth's `/exchange` mints (design spec §11.1): short-lived RS256 tokens, verified against `TOKEN_EXCHANGE_JWK_KEY_SET_URL` with issuer `TOKEN_EXCHANGE_ISSUER_URL` and audience `TOKEN_AUDIENCE` (default `dq`). Beyond the standard claims a token carries

```json
{
  "cnf": { "jkt": "<thumbprint of the caller's DPoP key>" },
  "grants": [
    {
      "subject": "did:dimo:veh…",
      "abilities": ["telemetry:read", "location:precise"],
      "windows": [["2026-09-01T00:00:00Z", "2026-09-08T00:00:00Z"]]
    },
    { "subject": "did:dimo:veh…", "abilities": ["raw:read"] }
  ]
}
```

Every authenticated request must also carry a `DPoP` header: an RFC 9449 proof for the request's method and URL, with `ath` over the token, signed by the key `cnf.jkt` names (`PUBLIC_BASE_URL` is the origin the proof's `htu` is checked against when dq sits behind a proxy). The token may be presented as `Authorization: DPoP <token>` or `Bearer <token>`. Browsers on the origins in `CORS_ALLOWED_ORIGINS` (comma-separated, e.g. `https://login.dev.dimo.org,http://localhost:3000`) may call `/query` directly: dq answers their preflights and allows the `Authorization`, `Content-Type` and `DPoP` headers.

A query's `subject` must be a grant subject, and each field's privileges (`@requiresAllOfPrivileges`, `@requiresOneOfPrivilege`) must be abilities the token holds for it. A grant's `windows` are the data timestamps its abilities may read: a query with `from`/`to` is clamped to the union of the subject's windows, a query with nothing covered is refused, and a query that straddles a gap in coverage is refused with the covered ranges named, so the caller splits it. A field's own abilities must then cover the whole clamped range; a read with no range (latest, snapshot, summary) needs the ability to cover the current time. Cloud-event reads take `raw:read` and have `after`/`before` clamped the same way. `documents:read` also serves them when the filter names only `dimo.document.*` types, so a v2 car's controller reads the car's details, its latest `dimo.document.thing.definition`:

```graphql
latestCloudEvent(subject: "did:dimo:…", filter: {type: "dimo.document.thing.definition"}) {
  header { id type subject source producer time }
  data
}
```

`latestCloudEvent` is null when nothing matches. The fetch gRPC port takes the same token as a bearer without the DPoP check and scopes each read to the subjects it names.

Each grant also carries `era`, the vehicle's control era the org host evaluated it in. With `DIRECTORY_URL` set, dq reads the vehicle's control state from did-directory (cached 5 seconds) and refuses a token whose era the vehicle has left, after a sale, a `revoke-since` or a tombstone, with 401 and `WWW-Authenticate: DPoP error="invalid_token", error_description="token_stale"` (gRPC: `Unauthenticated`, `token_stale`). Exchange again for a current token. When the directory cannot be read, dq serves each grant's windows only up to its last read that confirmed the era, drops live abilities, and answers 503 `control_unavailable` with `Retry-After` when nothing is left (gRPC: `Unavailable`). `REQUIRE_GRANT_ERA` (default false) also refuses grants without an era.

A deleted car's tombstone ends its final era. dq reads the control state for grants without an era too, and applies the deletion, in this order:

1. **Hard delete** (`hardDeleted`): a grant in any era the delete covers is `token_stale`, whatever `REQUIRE_GRANT_ERA` says: the final era, and the eras back to `hardDeletedFrom` that a revoke-since or an erasable sale opened. A grant without an era keeps only its windows before `hardDeletedFrom`, where the deleted history starts, and loses its live abilities, so earlier owners' history is still served; with no `hardDeletedFrom` (hard from the genesis era) it is `token_stale`.
2. **A grant with an era:** the era check above.
3. **Soft delete:** a grant without an era, on a deactivated car with no era in force, in a token issued at or after the final era's end, keeps its windows up to that end and loses its live abilities.
4. **Otherwise** a grant without an era is `token_stale` under `REQUIRE_GRANT_ERA`, and served unchecked without it.

A car left with nothing after a cut is `token_stale`. A tombstone is final, so during a directory outage the last read that found the car deleted decides it the same way; a grant without an era and no read on file within 2 hours 10 minutes gets `control_unavailable`. Metrics: `dq_token_era_missing_total` counts subjects whose grants carry no era, served unchecked; `dq_token_closed_era_total{mode="soft"|"hard"}` counts those served cut because the car was deleted, which `REQUIRE_GRANT_ERA` keeps serving.

In the charts, `TOKEN_EXCHANGE_ISSUER_URL` is dauth's `<public URL>/exchange` and `TOKEN_EXCHANGE_JWK_KEY_SET_URL` is `<public URL>/exchange/keys`; dev and prod read the directory in-cluster, at `http://did-directory-dev:8080` and `http://did-directory-prod:8080`, and leave `REQUIRE_GRANT_ERA` off.

## Migrating

### From Telemetry

The primary identifier for all queries is now the `subject` string. All `tokenId` parameters should be transformed into subject DIDs. The `did` parameters merely need to be renamed.

Enum values are now all consistently upper snake case, so `ignitionDetection` is now `IGNITION_DETECTION`.

The queries `attestations` and `vinVCLatest` queries have been removed. These can be replicated using queries imported from Fetch with appropriate filter settings. More specifically:

```graphql
# Before
attestations(tokenId: 42)

# After
cloudEvents(
  subject: "did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42",
  filter: {type: "dimo.attestation"}
)
```

```graphql
# Before
vinVCLatest(tokenId: 42)

# After
latestCloudEvent(
  subject: "did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42",
  filter: {type: "dimo.attestation", dataversion: "vin/v1.0"}
)
```

### From Fetch

The queries `indexes` and `latestIndex` have been removed. If a client does not want to incur the cost of loading the referenced documents, then it should not request the fields `data` or `dataBase64`. Note that we no longer expose the `indexKey` field, since clients have no way of making use of it.

## Storage backend (parse-on-read)

The service reads from a DuckLake catalog: decoded signals/events in `lake.signals`/`lake.events` and raw cloudevents in `lake.raw_events`, written by din and the materializer. DuckLake is the only backend — there is no query-backend switch.

Configure the catalog with `DUCKLAKE_CATALOG_DSN` (a Postgres DSN in prod for concurrent writers, or a local catalog-file path for single-node/tests) and `DUCKLAKE_DATA_PATH` (where parquet data files live — an `s3://` prefix in prod, a local directory in tests). `BLOB_BUCKET` is the bucket the fetch path presigns/downloads externalized cloudevent payloads from.

### Erasure of hard-deleted cars

din records each car the DIMO directory hard-deletes in `meta.din_erasures` and deletes its raw rows. The materializer follows that table when it exists; a missing table means nothing to erase. A car's final era is its rows with payload `timestamp >= hard_deleted_from`, or its whole history when `hard_deleted_from` is NULL.

- From the moment a car is listed, the materializer stops decoding its final-era rows.
- Once din sets `lake_done_at`, the materializer's next caught-up pass deletes the car's final-era rows from `lake.signals` and `lake.events` and recounts them, because a DELETE racing din's compaction can remove nothing. It then recomputes the car's `signals_latest` rows (bounded at the daily watermark) and `events_latest` rows, rebuilds `raw_types_latest`, and checks that none of those rollups still holds an erased-era or duplicate row for the car (their DELETEs can lose the same race). Only then does it delete and refold the car's signals-latest KV key from the recomputed rollup, so negative serving still answers the car's earlier era. Last, it writes `meta.dq_erasures (subject, hard_deleted_from, done_at)`. din rewrites the data files once `done_at` is set. A failed attempt is redone from the start about a minute later. A pass takes on at most 8 cars, so a bulk hard-delete is worked off over several passes, and the KV half of a pass gets one 30 s budget that its first failure ends.

`dq_materializer_erase_pending` counts the cars din has finished with that dq has not. `DQErasureStalled` fires when it stays above zero for an hour.

### Seeding a local catalog

`cmd/dq-seed` plays din for a local run: it writes `dimo.status` events carrying a speed signal into `lake.raw_events` in din's shape and decodes them once, so dq boots over a catalog that already has signals. The catalog file has one writer, so run it before starting dq. did-directory's `scripts/demo.sh` uses it.

```bash
go run ./cmd/dq-seed -catalog /data/catalog.ducklake -data-path /data/lake \
  -subject did:dimo:… -from 2026-09-22T17:00:00Z -every 2s
```

### Single-node quickstart

Run against a local DuckLake catalog file; the materializer decodes din's raw_events into it:

```bash
DUCKLAKE_CATALOG_DSN=/data/catalog.ducklake \
DUCKLAKE_DATA_PATH=/data/lake \
BLOB_BUCKET=/data/pipeline \
MATERIALIZER_ENABLED=true \
go run ./cmd/dq
```

Once dq on DuckDB 2.0 has written to a catalog file, DuckDB 1.5 (din, or an older dq) can't use it again: 2.0 writes the `.ducklake` file in its own storage format, so 1.5 either refuses to open it or, until 2.0 checkpoints it, opens it and silently misses 2.0's writes. `DUCKLAKE_VERSION` keeps only a Postgres catalog usable by 1.5.

**Local dev:** the whole query surface — signals, events, raw, segments, and the eventrepo fetch path — is served from DuckLake (the catalog plus S3, or entirely from a local catalog + parquet). The fastest way to see the full parse-on-read path run with zero infra is the test suite, which exercises raw bundles → materializer → DuckDB → real GraphQL execution end to end:

```bash
go test ./tests/ -run 'TestDuckLake_MaterializeFromRawEvents|TestDISParity'
```

No external query engine is required.
