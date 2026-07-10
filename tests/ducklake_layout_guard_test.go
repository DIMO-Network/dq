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
