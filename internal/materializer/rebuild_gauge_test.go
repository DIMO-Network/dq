package materializer

import (
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scale review R3 #20: LAKE_REBUILD_ROLLUP_ON_BOOT (and the dirty-set overflow
// escalation) runs an O(history) full-base rollup rebuild on the decode
// goroutine while the pod reports Ready — decode lag grows for the rebuild's
// duration with nothing on a dashboard saying why. The gauge makes the
// rebuild-in-progress state observable so ops can distinguish "materializer
// wedged" from "materializer rebuilding" and alert on unexpectedly long
// rebuilds.
func TestRollupRebuildGauge(t *testing.T) {
	assert.Zero(t, testutil.ToFloat64(rollupRebuildRunning), "gauge starts at 0")

	err := trackRollupRebuild(func() error {
		assert.Equal(t, 1.0, testutil.ToFloat64(rollupRebuildRunning), "gauge is 1 while a rebuild runs")
		return nil
	})
	require.NoError(t, err)
	assert.Zero(t, testutil.ToFloat64(rollupRebuildRunning), "gauge returns to 0 after success")

	boom := errors.New("rebuild failed")
	err = trackRollupRebuild(func() error { return boom })
	require.ErrorIs(t, err, boom)
	assert.Zero(t, testutil.ToFloat64(rollupRebuildRunning), "gauge returns to 0 after failure (no stuck 1)")
}

// The daily rollup seed opens its span with `defer beginRollupRebuild()()`
// inside whatever span its caller holds; nesting must keep the gauge at 1
// until the OUTERMOST span closes, or the alert's `for:` timer resets.
func TestRollupRebuildGaugeNested(t *testing.T) {
	require.NoError(t, trackRollupRebuild(func() error {
		end := beginRollupRebuild()
		assert.Equal(t, 1.0, testutil.ToFloat64(rollupRebuildRunning))
		end()
		assert.Equal(t, 1.0, testutil.ToFloat64(rollupRebuildRunning), "an inner span closing must not drop the gauge")
		return nil
	}))
	assert.Zero(t, testutil.ToFloat64(rollupRebuildRunning), "the outer span closing drops it")
}
