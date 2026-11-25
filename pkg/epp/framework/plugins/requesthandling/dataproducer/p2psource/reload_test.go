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

package p2psource

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
)

func registerP2PSourceFactoryForTest(t *testing.T) {
	t.Helper()
	prevFactory, hadFactory := fwkplugin.Registry[PluginType]
	prevMeta, hadMeta := fwkplugin.RegistryMetadata[PluginType]
	fwkplugin.Register(PluginType, fwkplugin.StabilityBeta, PluginFactory)
	t.Cleanup(func() {
		if hadFactory {
			fwkplugin.Registry[PluginType] = prevFactory
		} else {
			delete(fwkplugin.Registry, PluginType)
		}
		if hadMeta {
			fwkplugin.RegistryMetadata[PluginType] = prevMeta
		} else {
			delete(fwkplugin.RegistryMetadata, PluginType)
		}
	})
}

func TestReloadValidationErrors(t *testing.T) {
	built, err := PluginFactory("p2p", nil, fwkplugin.NewEppHandle(t.Context(), nil))
	require.NoError(t, err)
	p := built.(*Producer)

	tests := []struct {
		name   string
		params json.RawMessage
	}{
		{
			name:   "malformed_json",
			params: json.RawMessage(`{"minCachedTokenDelta":"bad"}`),
		},
		{
			name:   "unknown_field",
			params: json.RawMessage(`{"unknownField":true}`),
		},
		{
			name:   "invalid_delta",
			params: json.RawMessage(`{"minCachedTokenDelta":-5}`),
		},
		{
			name:   "invalid_port",
			params: json.RawMessage(`{"p2pConnectorPort":70000}`),
		},
		{
			name:   "invalid_cost_model",
			params: json.RawMessage(`{"costModel":{"prefillMicrosecondsPerToken":5,"transferMicrosecondsPerToken":10}}`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := p.Reload(fwkplugin.StrictDecoder(tc.params), nil)
			require.Error(t, err)
			assert.NotErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)
		})
	}
}

func TestReloadStagePoolTTFTToggleAndDrainingStreams(t *testing.T) {
	resetMetrics()
	t.Cleanup(resetMetrics)
	registerP2PSourceFactoryForTest(t)

	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	// Gen 1: ttftByDecision=false -> bare *Producer, core.ps nil.
	h1 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool1 := loader.NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("p2p", PluginType, json.RawMessage(`{"minCachedTokenDelta":16}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	p1, ok := raw1.(*Producer)
	require.True(t, ok)
	assert.Nil(t, p1.pluginState())
	assert.Equal(t, 16, p1.minCachedTokenDelta)

	// Aborted stage enabling ttftByDecision must not initialize core.ps.
	hAbort := fwkplugin.NewEppHandle(t.Context(), nil)
	poolAbort := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("p2p", PluginType, json.RawMessage(`{"minCachedTokenDelta":32,"ttftByDecision":true}`), hAbort)
	require.NoError(t, err)
	assert.Nil(t, p1.pluginState())
	poolAbort.Abort()
	assert.Nil(t, p1.pluginState())

	// Gen 2: enable ttftByDecision -> *ttftRecorder sharing core, CommitFunc initializes core.ps once.
	h2 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool2 := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("p2p", PluginType, json.RawMessage(`{"minCachedTokenDelta":32,"ttftByDecision":true}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{"p2p"}, diff2.Reloaded)
	assert.Same(t, gen1["p2p"].Core, gen2["p2p"].Core)

	r2, ok := raw2.(*ttftRecorder)
	require.True(t, ok)
	assert.Same(t, p1.core, r2.core)
	ps2 := r2.pluginState()
	require.NotNil(t, ps2)
	assert.Equal(t, 32, r2.minCachedTokenDelta)

	// Start a streaming request on Gen 2 before reloading to Gen 3.
	drainReq := preRequest(r2.Producer, "req-drain", peer("10.0.0.2", 64))
	require.NoError(t, r2.PreRequest(t.Context(), drainReq, decodeOnly(endpoint(r2.Producer, "pod-a", "10.0.0.1", 1))))

	// Gen 3: reload from *ttftRecorder back to ttftByDecision=false with nil CommitFunc.
	directInst, directCommit, err := r2.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"minCachedTokenDelta":64,"ttftByDecision":false}`)), nil)
	require.NoError(t, err)
	assert.Nil(t, directCommit)
	_, ok = directInst.(*Producer)
	assert.True(t, ok)

	h3 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool3 := loader.NewStagePool(t.Context(), 3, gen2, metricsMgr.BeginStage())
	raw3, err := pool3.Resolve("p2p", PluginType, json.RawMessage(`{"minCachedTokenDelta":64,"ttftByDecision":false}`), h3)
	require.NoError(t, err)
	gen3, diff3 := pool3.Commit()
	assert.Equal(t, []string{"p2p"}, diff3.Reloaded)
	assert.Same(t, gen2["p2p"].Core, gen3["p2p"].Core)

	p3, ok := raw3.(*Producer)
	require.True(t, ok)
	assert.Same(t, r2.core, p3.core)
	assert.Equal(t, 64, p3.minCachedTokenDelta)

	// Gen 3 requests must not store orphaned decisions in core.ps because p3 has no ResponseBody hook.
	gen3Req := preRequest(p3, "req-gen3-no-ttft", peer("10.0.0.2", 96))
	require.NoError(t, p3.PreRequest(t.Context(), gen3Req, decodeOnly(endpoint(p3, "pod-a", "10.0.0.1", 1))))
	_, err = fwkplugin.ReadPluginStateKey[*decisionState](ps2, "req-gen3-no-ttft", decisionStateKey)
	assert.ErrorIs(t, err, fwkplugin.ErrNotFound)

	// Draining Gen 2 stream completes after Gen 3 commit and still records its TTFT via core.ps.Load().
	received := time.Unix(1000, 0)
	r2.ResponseBody(t.Context(), drainReq, &fwkrh.Response{
		EndOfStream:         true,
		Streaming:           true,
		TerminationCause:    fwkrh.TerminationCauseNatural,
		ReceivedTimestamp:   received,
		FirstTokenTimestamp: received.Add(2 * time.Second),
	}, nil)
	assert.Equal(t, map[string][2]float64{"pulled,none": {1, 2}}, histogramObserved(t, requestTTFT, "outcome", "cost_margin"))

	// Gen 4: re-enable ttftByDecision -> reuses the exact same PluginState via sync.Once.
	h4 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool4 := loader.NewStagePool(t.Context(), 4, gen3, metricsMgr.BeginStage())
	raw4, err := pool4.Resolve("p2p", PluginType, json.RawMessage(`{"minCachedTokenDelta":48,"ttftByDecision":true}`), h4)
	require.NoError(t, err)
	gen4, _ := pool4.Commit()
	r4, ok := raw4.(*ttftRecorder)
	require.True(t, ok)
	assert.Same(t, ps2, r4.pluginState())

	loader.ReleaseManagedPlugins(gen1)
	loader.ReleaseManagedPlugins(gen2)
	loader.ReleaseManagedPlugins(gen3)
	assert.NoError(t, r4.core.ctx.Err())
	loader.ReleaseManagedPlugins(gen4)
	assert.ErrorIs(t, r4.core.ctx.Err(), context.Canceled)
}

func TestReloadConcurrentStreamsAndConfigUpdatesRace(t *testing.T) {
	resetMetrics()
	t.Cleanup(resetMetrics)

	h := fwkplugin.NewEppHandle(t.Context(), nil)
	built1, err := PluginFactory("p2p", fwkplugin.StrictDecoder(json.RawMessage(`{"minCachedTokenDelta":16,"ttftByDecision":false}`)), h)
	require.NoError(t, err)
	p1 := built1.(*Producer)

	raw2, commit2, err := p1.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"minCachedTokenDelta":16,"ttftByDecision":true}`)), h)
	require.NoError(t, err)
	r2 := raw2.(*ttftRecorder)

	raw3, commit3, err := r2.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"minCachedTokenDelta":32,"ttftByDecision":false}`)), h)
	require.NoError(t, err)
	p3 := raw3.(*Producer)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 40 {
			req := preRequest(p1, fmt.Sprintf("g1-%d", i), peer("10.0.0.2", 64))
			assert.NoError(t, p1.PreRequest(context.Background(), req, decodeOnly(endpoint(p1, "pod-a", "10.0.0.1", 1))))
		}
	}()
	go func() {
		defer wg.Done()
		commit2()
		received := time.Unix(2000, 0)
		for i := range 40 {
			req := preRequest(r2.Producer, fmt.Sprintf("g2-%d", i), peer("10.0.0.2", 64))
			assert.NoError(t, r2.PreRequest(context.Background(), req, decodeOnly(endpoint(r2.Producer, "pod-a", "10.0.0.1", 1))))
			r2.ResponseBody(context.Background(), req, &fwkrh.Response{
				EndOfStream:         true,
				Streaming:           true,
				TerminationCause:    fwkrh.TerminationCauseNatural,
				ReceivedTimestamp:   received,
				FirstTokenTimestamp: received.Add(500 * time.Millisecond),
			}, nil)
		}
	}()
	go func() {
		defer wg.Done()
		if commit3 != nil {
			commit3()
		}
		for i := range 40 {
			req := preRequest(p3, fmt.Sprintf("g3-%d", i), peer("10.0.0.2", 64))
			assert.NoError(t, p3.PreRequest(context.Background(), req, decodeOnly(endpoint(p3, "pod-a", "10.0.0.1", 1))))
		}
	}()
	wg.Wait()
}
