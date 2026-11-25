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

package thunderagent

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func registerThunderAgentForTest(t *testing.T) {
	t.Helper()
	fwkplugin.Register(ThunderAgentPluginType, fwkplugin.StabilityAlpha, Factory)
	t.Cleanup(func() {
		delete(fwkplugin.Registry, ThunderAgentPluginType)
		delete(fwkplugin.RegistryMetadata, ThunderAgentPluginType)
	})
}

func TestReloadValidation(t *testing.T) {
	a := newTestAgent(testConfig())

	cases := []struct {
		name string
		raw  string
	}{
		{name: "unknown_field", raw: `{"unknownField": 1}`},
		{name: "invalid_duration", raw: `{"forceAdmitTimeout": "soon"}`},
		{name: "negative_grace_period", raw: `{"idleGracePeriod": "-1s"}`},
		{name: "zero_ratio", raw: `{"usableCapacityRatio": 0}`},
		{name: "zero_fallback_capacity", raw: `{"fallbackCapacityTokens": 0}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next, commit, err := a.Reload(fwkplugin.StrictDecoder([]byte(tc.raw)), nil)
			require.Error(t, err)
			assert.Nil(t, next)
			assert.Nil(t, commit)
		})
	}
}

func TestReloadStagePoolPreservesLedgerAndMetrics(t *testing.T) {
	origInterval := sweepInterval
	sweepInterval = 10 * time.Millisecond
	t.Cleanup(func() { sweepInterval = origInterval })

	registerThunderAgentForTest(t)
	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	h1 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool1 := loader.NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("ta", ThunderAgentPluginType, json.RawMessage(`{"fallbackCapacityTokens":1000,"usableCapacityRatio":1.0,"idleGracePeriod":"30s","forceAdmitTimeout":"10m"}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	a1 := raw1.(*ThunderAgent)
	podA := schedEndpoint("pod-a", 0, 0)
	podB := schedEndpoint("pod-b", 0, 0)
	runTurn(t, a1, "s1", podA, 400, 300)

	// Aborted stage must leave shared sessionManager TTL and grace period unchanged.
	hAbort := fwkplugin.NewEppHandle(t.Context(), nil)
	poolAbort := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("ta", ThunderAgentPluginType, json.RawMessage(`{"fallbackCapacityTokens":2000,"usableCapacityRatio":0.5,"idleGracePeriod":"5s","forceAdmitTimeout":"30m"}`), hAbort)
	require.NoError(t, err)
	a1.mgr.mu.Lock()
	assert.Equal(t, 20*time.Minute, a1.mgr.ttl)
	assert.Equal(t, 30*time.Second, a1.mgr.idleGracePeriod)
	a1.mgr.mu.Unlock()
	poolAbort.Abort()
	a1.mgr.mu.Lock()
	assert.Equal(t, 20*time.Minute, a1.mgr.ttl)
	assert.Equal(t, 30*time.Second, a1.mgr.idleGracePeriod)
	a1.mgr.mu.Unlock()

	// Committed reload preserves ledger and collectors, updates thresholds, and keeps runSweep alive.
	h2 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool2 := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("ta", ThunderAgentPluginType, json.RawMessage(`{"fallbackCapacityTokens":2000,"usableCapacityRatio":0.5,"idleGracePeriod":"0s","forceAdmitTimeout":"2m"}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen2) })
	assert.Equal(t, []string{"ta"}, diff2.Reloaded)

	a2 := raw2.(*ThunderAgent)
	assert.Same(t, a1.mgr, a2.mgr)
	assert.Same(t, a1.metrics, a2.metrics)
	assert.Equal(t, float64(2000), a2.fallbackCapacityTokens)
	assert.Equal(t, 0.5, a2.usableCapacityRatio)
	assert.Equal(t, 2*time.Minute, a2.forceAdmitTimeout)

	a2.mgr.mu.Lock()
	assert.Equal(t, 10*time.Minute, a2.mgr.ttl)
	assert.Zero(t, a2.mgr.idleGracePeriod)
	a2.mgr.mu.Unlock()

	scores := a2.Score(t.Context(), newRequest("s1", 400), []fwksched.Endpoint{podA, podB})
	assert.Equal(t, 1.0, scores[podA])
	assert.Equal(t, 0.0, scores[podB])

	gauges := gather(t, promReg)
	assert.Equal(t, float64(1), gauges[`sessions{state="idle"}`])
	assert.Equal(t, float64(300), gauges[`endpoint_working_set_tokens{endpoint="default/pod-a"}`])

	// Retiring Gen 1 must keep the shared core context and sweep loop active.
	loader.ReleaseManagedPlugins(gen1)
	a2.mgr.mu.Lock()
	a2.mgr.sessions["s1"].lastActivity = time.Now().Add(-15 * time.Minute)
	a2.mgr.mu.Unlock()

	require.Eventually(t, func() bool {
		_, ok := sessionOf(a2, "s1")
		return !ok
	}, 2*time.Second, 10*time.Millisecond)
}

func TestReloadConcurrentAccess(t *testing.T) {
	ctx := t.Context()
	h := fwkplugin.NewEppHandle(ctx, nil, fwkplugin.WithMetricsRecorder(prometheus.NewRegistry()))
	raw1, err := Factory("ta", fwkplugin.StrictDecoder([]byte(`{"fallbackCapacityTokens":2000,"usableCapacityRatio":0.8,"idleGracePeriod":"10s","forceAdmitTimeout":"5m"}`)), h)
	require.NoError(t, err)
	a1 := raw1.(*ThunderAgent)

	nextRaw, commit, err := a1.Reload(fwkplugin.StrictDecoder([]byte(`{"fallbackCapacityTokens":4000,"usableCapacityRatio":0.6,"idleGracePeriod":"1s","forceAdmitTimeout":"15m"}`)), h)
	require.NoError(t, err)
	a2 := nextRaw.(*ThunderAgent)

	podA := schedEndpoint("pod-a", 0, 0)
	podB := schedEndpoint("pod-b", 0, 0)
	dlPods := []fwkdl.Endpoint{dlEndpoint("pod-a"), dlEndpoint("pod-b")}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 100 {
			sid := "g1-" + strconv.Itoa(i%5)
			a1.Saturation(ctx, dlPods)
			_, _ = a1.Pick(ctx, bandOf(makeQueue(sid, time.Now(), 400)))
			_ = a1.Score(ctx, newRequest(sid, 400), []fwksched.Endpoint{podA, podB})
			req := newRequest(sid, 400)
			_ = a1.PreRequest(ctx, req, schedulingResultFor(podA))
			a1.ResponseBody(ctx, req, endOfStream(200, 100), nil)
		}
	}()
	go func() {
		defer wg.Done()
		commit()
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			sid := "g2-" + strconv.Itoa(i%5)
			a2.Saturation(ctx, dlPods)
			_, _ = a2.Pick(ctx, bandOf(makeQueue(sid, time.Now(), 400)))
			_ = a2.Score(ctx, newRequest(sid, 400), []fwksched.Endpoint{podA, podB})
			req := newRequest(sid, 400)
			_ = a2.PreRequest(ctx, req, schedulingResultFor(podB))
			a2.ResponseBody(ctx, req, endOfStream(300, 150), nil)
			_, _ = a2.DumpState()
		}
	}()
	wg.Wait()
}
