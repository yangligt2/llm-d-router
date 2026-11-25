/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package metrics

import (
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigReloadMetricsLifecycle(t *testing.T) {
	Register()
	Reset()
	t.Cleanup(Reset)

	InitConfigReloadMetrics("111111111111")
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigActiveGeneration), 0)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigInSync), 0)
	assert.InDelta(t, 0.0, promtestutil.ToFloat64(llmdConfigLastReloadSuccessTimestamp), 0)
	assert.Equal(t, 1, promtestutil.CollectAndCount(llmdConfigInfo))
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigInfo.WithLabelValues("1", "111111111111")), 0)

	RecordConfigReloadFailure(ConfigReloadResultInvalid, 25*time.Millisecond)
	assert.InDelta(t, 0.0, promtestutil.ToFloat64(llmdConfigInSync), 0)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigReloadTotal.WithLabelValues(ConfigReloadResultInvalid)), 0)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigActiveGeneration), 0)

	SetConfigInSync(true)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigInSync), 0)

	commitTime := time.Unix(1700000000, 456789000)
	RecordConfigReloadSuccess(2, "222222222222", 40*time.Millisecond, commitTime)
	assert.InDelta(t, 2.0, promtestutil.ToFloat64(llmdConfigActiveGeneration), 0)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigInSync), 0)
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigReloadTotal.WithLabelValues(ConfigReloadResultSuccess)), 0)
	// Sub-second timestamp precision must be preserved rather than truncated to integer seconds.
	gotTS := promtestutil.ToFloat64(llmdConfigLastReloadSuccessTimestamp)
	require.InDelta(t, 1700000000.456789, gotTS, 1e-6)
	// Prior (generation, content_hash) tuple must be deleted on swap.
	assert.Equal(t, 1, promtestutil.CollectAndCount(llmdConfigInfo))
	assert.InDelta(t, 1.0, promtestutil.ToFloat64(llmdConfigInfo.WithLabelValues("2", "222222222222")), 0)
}
