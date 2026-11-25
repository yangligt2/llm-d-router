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

package sessionstate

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

func registerSessionStateFactoryForTest(t *testing.T) {
	t.Helper()
	prevFactory, hadFactory := fwkplugin.Registry[SessionStateProducerType]
	prevMeta, hadMeta := fwkplugin.RegistryMetadata[SessionStateProducerType]
	fwkplugin.Register(SessionStateProducerType, fwkplugin.StabilityBeta, Factory)
	t.Cleanup(func() {
		if hadFactory {
			fwkplugin.Registry[SessionStateProducerType] = prevFactory
		} else {
			delete(fwkplugin.Registry, SessionStateProducerType)
		}
		if hadMeta {
			fwkplugin.RegistryMetadata[SessionStateProducerType] = prevMeta
		} else {
			delete(fwkplugin.RegistryMetadata, SessionStateProducerType)
		}
	})
}

func TestReloadValidationErrors(t *testing.T) {
	t.Parallel()
	producer := newTestProducer(t)

	tests := []struct {
		name   string
		params json.RawMessage
	}{
		{
			name:   "malformed_json",
			params: json.RawMessage(`not-json`),
		},
		{
			name:   "unknown_field",
			params: json.RawMessage(`{"unknown":1}`),
		},
		{
			name:   "negative_ttl",
			params: json.RawMessage(`{"evictionTtlSeconds":-1,"evictionSweepSeconds":10}`),
		},
		{
			name:   "zero_sweep",
			params: json.RawMessage(`{"evictionSweepSeconds":0}`),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := producer.Reload(fwkplugin.StrictDecoder(tc.params), nil)
			require.Error(t, err)
			assert.NotErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)
		})
	}
}

func TestReloadPreservesSessionRegistryAndReconfiguresSweeper(t *testing.T) {
	registerSessionStateFactoryForTest(t)
	metricsMgr := loader.NewMetricsManager(prometheus.NewRegistry())

	// Gen 1: eviction disabled (evictionTtlSeconds=0), so sweeper goroutine is not started yet.
	h1 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool1 := loader.NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve(SessionStateProducerType, SessionStateProducerType,
		json.RawMessage(`{"evictionTtlSeconds":0,"evictionSweepSeconds":10}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()
	p1 := raw1.(*Producer)

	ttl1, sweep1 := p1.core.config()
	assert.Zero(t, ttl1)
	assert.Equal(t, 10*time.Second, sweep1)
	p1.core.mu.Lock()
	assert.False(t, p1.core.running)
	p1.core.mu.Unlock()

	// Record a completed turn in Gen 1.
	req1 := requestWithAgentIdentity("session-persist")
	req1.RequestID = "req-1"
	require.NoError(t, p1.RequestHeader(t.Context(), req1))
	require.NoError(t, p1.PreRequest(t.Context(), req1, resultWithProfiles(1)))
	p1.ResponseBody(t.Context(), req1, finalResponse(fwkrh.TerminationCauseNatural, 20, 30), nil)

	// Aborted stage enabling eviction must neither mutate config nor start the sweeper.
	hAbort := fwkplugin.NewEppHandle(t.Context(), nil)
	poolAbort := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve(SessionStateProducerType, SessionStateProducerType,
		json.RawMessage(`{"evictionTtlSeconds":30,"evictionSweepSeconds":5}`), hAbort)
	require.NoError(t, err)
	poolAbort.Abort()

	ttlAfterAbort, _ := p1.core.config()
	assert.Zero(t, ttlAfterAbort)
	p1.core.mu.Lock()
	assert.False(t, p1.core.running)
	p1.core.mu.Unlock()

	// Gen 2: enable eviction with long TTL -> starts sweeper while preserving Gen 1 session state.
	h2 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool2 := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve(SessionStateProducerType, SessionStateProducerType,
		json.RawMessage(`{"evictionTtlSeconds":3600,"evictionSweepSeconds":60}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{SessionStateProducerType}, diff2.Reloaded)
	assert.Same(t, gen1[SessionStateProducerType].Core, gen2[SessionStateProducerType].Core)

	p2 := raw2.(*Producer)
	assert.Same(t, p1.core, p2.core)
	p2.core.mu.Lock()
	assert.True(t, p2.core.running)
	p2.core.mu.Unlock()

	req2 := requestWithAgentIdentity("session-persist")
	req2.RequestID = "req-2"
	require.NoError(t, p2.RequestHeader(t.Context(), req2))
	state, ok := ReadSessionState(req2)
	require.True(t, ok)
	assert.Equal(t, int64(1), state.TurnsTaken)
	assert.Equal(t, int64(1), state.CompletedRequests)
	assert.Equal(t, int64(20), state.TotalInputTokens)
	assert.Equal(t, int64(30), state.TotalOutputTokens)
	p2.RequestAbandoned(t.Context(), req2)

	// Gen 3: disable eviction (TTL=0) -> sweeper stops ticker without exiting core lifecycle,
	// then Gen 4 re-enables eviction with a fast sweep (5ms) and short TTL (1s) to evict aged session.
	h3 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool3 := loader.NewStagePool(t.Context(), 3, gen2, metricsMgr.BeginStage())
	_, err = pool3.Resolve(SessionStateProducerType, SessionStateProducerType,
		json.RawMessage(`{"evictionTtlSeconds":0,"evictionSweepSeconds":0.005}`), h3)
	require.NoError(t, err)
	gen3, _ := pool3.Commit()

	past := time.Now().Add(-10 * time.Second)
	setRegistrySessionTimes(t, &p2.core.registry, "session-persist", past, past)
	setRegistryLastResponseAt(t, &p2.core.registry, "session-persist", past)
	require.Equal(t, 1, registrySessionCount(&p2.core.registry))

	h4 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool4 := loader.NewStagePool(t.Context(), 4, gen3, metricsMgr.BeginStage())
	raw4, err := pool4.Resolve(SessionStateProducerType, SessionStateProducerType,
		json.RawMessage(`{"evictionTtlSeconds":1,"evictionSweepSeconds":0.005}`), h4)
	require.NoError(t, err)
	gen4, _ := pool4.Commit()
	p4 := raw4.(*Producer)
	assert.Same(t, p1.core, p4.core)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Zero(c, registrySessionCount(&p4.core.registry))
	}, 2*time.Second, 5*time.Millisecond)

	loader.ReleaseManagedPlugins(gen1)
	loader.ReleaseManagedPlugins(gen2)
	loader.ReleaseManagedPlugins(gen3)
	loader.ReleaseManagedPlugins(gen4)
}

func TestReloadConcurrentRequestsAndSweeperReconfigRace(t *testing.T) {
	t.Parallel()

	h := fwkplugin.NewEppHandle(t.Context(), nil)
	raw1, err := Factory(SessionStateProducerType,
		fwkplugin.StrictDecoder(json.RawMessage(`{"evictionTtlSeconds":0.05,"evictionSweepSeconds":0.005}`)), h)
	require.NoError(t, err)
	p1 := raw1.(*Producer)

	raw2, commit2, err := p1.Reload(
		fwkplugin.StrictDecoder(json.RawMessage(`{"evictionTtlSeconds":0,"evictionSweepSeconds":0.01}`)), h)
	require.NoError(t, err)
	p2 := raw2.(*Producer)

	raw3, commit3, err := p2.Reload(
		fwkplugin.StrictDecoder(json.RawMessage(`{"evictionTtlSeconds":0.02,"evictionSweepSeconds":0.003}`)), h)
	require.NoError(t, err)
	p3 := raw3.(*Producer)

	var wg sync.WaitGroup
	producers := []*Producer{p1, p2, p3}
	for idx, prod := range producers {
		wg.Add(1)
		go func(worker int, p *Producer) {
			defer wg.Done()
			for i := range 40 {
				req := requestWithAgentIdentity(fmt.Sprintf("session-%d", i%6))
				req.RequestID = fmt.Sprintf("req-%d-%d", worker, i)
				assert.NoError(t, p.RequestHeader(context.Background(), req))
				assert.NoError(t, p.PreRequest(context.Background(), req, resultWithProfiles(1)))
				p.ResponseBody(context.Background(), req, finalResponse(fwkrh.TerminationCauseNatural, 5, 5), nil)
			}
		}(idx, prod)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		commit2()
		commit3()
	}()
	wg.Wait()
}
