// ducklake_layout_guard_test.go proves the bucket-count layout guard (scale
// review R3 #14): subject_bucket bucketing (NumLatestBuckets=256) is baked
// into every at-rest row and every read predicate, and din/dq must agree on
// it forever. A binary compiled with a different bucket count writing into an
// existing catalog would corrupt reads silently (rows land in buckets queries
// never probe). The materializer stamps the catalog with its bucket count on
// first boot and refuses to start against a catalog stamped differently —
// re-bucketing requires an explicit full-rewrite migration, not a config flip.
package tests

import (
	"context"
	"testing"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckLake_LayoutGuardStampsAndEnforcesBucketCount(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()

	// First boot stamps the catalog.
	_, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	var stamped string
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT value FROM meta.dq_layout WHERE key = 'num_latest_buckets'").Scan(&stamped))
	assert.Equal(t, "256", stamped)

	// Re-boot against the same catalog: idempotent, still fine.
	_, err = materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)

	// A catalog stamped with a DIFFERENT bucket count must refuse to boot.
	_, err = db.ExecContext(ctx, "UPDATE meta.dq_layout SET value = '128' WHERE key = 'num_latest_buckets'")
	require.NoError(t, err)
	_, err = materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.Error(t, err, "a bucket-count mismatch must refuse to boot")
	assert.Contains(t, err.Error(), "bucket", "the error must say what is wrong")
	assert.Contains(t, err.Error(), "128")
}

// The stamp lives in the catalog's side database (meta), which every dq
// attaches with the DUCKLAKE_VERSION pin (#70) — the materializer read-write,
// the query fleet READ_ONLY. Stamping must not move the catalog's format
// version, and a read-only reader of the same catalog must still attach and
// see the stamp the writer left (it never writes one: only the materializer
// runs the guard).
func TestDuckLake_LayoutGuardWithPinnedAndReadOnlyAttach(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	writer := newLakeService(t, dir)
	_, err := materializer.NewDuckLakeMaterializer(ctx, writer.DB(), zerolog.Nop())
	require.NoError(t, err)
	var version string
	require.NoError(t, writer.DB().QueryRowContext(ctx,
		`SELECT value FROM __ducklake_metadata_lake.ducklake_metadata WHERE key = 'version'`).Scan(&version))
	assert.Equal(t, duck.DefaultDuckLakeVersion, version, "stamping must leave the catalog at the pinned format version")
	// A file catalog admits one writer process at a time; release it before
	// the reader attaches, as a query pod would on its own node.
	require.NoError(t, writer.Close())

	reader, err := duck.NewService(duck.Config{
		DuckLakeEnabled: true,
		CatalogDSN:      dir + "/catalog.ducklake",
		DataPath:        dir + "/lakedata",
		ReadOnly:        true,
	})
	require.NoError(t, err, "a read-only reader must attach a stamped catalog")
	t.Cleanup(func() { _ = reader.Close() })
	var stamped string
	require.NoError(t, reader.DB().QueryRowContext(ctx,
		"SELECT value FROM meta.dq_layout WHERE key = 'num_latest_buckets'").Scan(&stamped))
	assert.Equal(t, "256", stamped, "the reader sees the writer's stamp")
	require.NoError(t, reader.DB().QueryRowContext(ctx,
		`SELECT value FROM __ducklake_metadata_lake.ducklake_metadata WHERE key = 'version'`).Scan(&version))
	assert.Equal(t, duck.DefaultDuckLakeVersion, version)
}
