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

package multimodal

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func registerMMFactoryForTest(t *testing.T) {
	t.Helper()
	prevFactory, hadFactory := fwkplugin.Registry[ProducerType]
	prevMeta, hadMeta := fwkplugin.RegistryMetadata[ProducerType]
	fwkplugin.Register(ProducerType, fwkplugin.StabilityBeta, Factory)
	t.Cleanup(func() {
		if hadFactory {
			fwkplugin.Registry[ProducerType] = prevFactory
		} else {
			delete(fwkplugin.Registry, ProducerType)
		}
		if hadMeta {
			fwkplugin.RegistryMetadata[ProducerType] = prevMeta
		} else {
			delete(fwkplugin.RegistryMetadata, ProducerType)
		}
	})
}

func TestReloadValidationErrors(t *testing.T) {
	p := newTestProducer(t, &Parameters{CacheSizeInMBPerServer: 8}, nil)

	tests := []struct {
		name   string
		params json.RawMessage
	}{
		{
			name:   "malformed_json",
			params: json.RawMessage(`{"cacheSizeInMBPerServer":"bad"}`),
		},
		{
			name:   "unknown_field",
			params: json.RawMessage(`{"unknownField":1}`),
		},
		{
			name:   "ambiguous_mb_and_embeddings",
			params: json.RawMessage(`{"cacheSizeInMBPerServer":4,"cacheSizeInEmbeddingsPerServer":512}`),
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

func TestReloadGeometryMismatchFallsBackToFactory(t *testing.T) {
	mbProducer := newTestProducer(t, &Parameters{CacheSizeInMBPerServer: 8}, nil)
	_, _, err := mbProducer.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"cacheSizeInEmbeddingsPerServer":512}`)), nil)
	require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)

	embProducer := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 512}, nil)
	_, _, err = embProducer.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"cacheSizeInMBPerServer":8}`)), nil)
	require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)
}

func TestReloadStagePoolLifecycleAndShrinkEviction(t *testing.T) {
	registerMMFactoryForTest(t)
	metricsMgr := loader.NewMetricsManager(prometheus.NewRegistry())

	podA := k8stypes.NamespacedName{Namespace: "default", Name: "pod-a"}
	podB := k8stypes.NamespacedName{Namespace: "default", Name: "pod-b"}
	epA := newEndpoint(podA)

	// Gen 1: capacity = 4 items (8 MiB at 2 MiB/item).
	h1 := fwkplugin.NewEppHandle(t.Context(), func() []k8stypes.NamespacedName {
		return []k8stypes.NamespacedName{podA, podB}
	})
	pool1 := loader.NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("mm", ProducerType, json.RawMessage(`{"cacheSizeInMBPerServer":8}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()
	p1 := raw1.(*Producer)
	require.Equal(t, 4, p1.cacheSize)

	// Pin "pinned" via an in-flight Gen 1 request, and commit 3 unreferenced LRU items ("old-1", "old-2", "old-3").
	pinnedReq := requestWithHashes("req-pinned", map[string]int{"pinned": 1})
	require.NoError(t, p1.Produce(t.Context(), pinnedReq, []fwksched.Endpoint{epA}))
	require.NoError(t, p1.PreRequest(t.Context(), pinnedReq, schedulingResult(epA)))

	p1.putCacheEntry("old-1", podA)
	p1.putCacheEntry("old-2", podA)
	p1.putCacheEntry("old-3", podA, podB)

	// Aborted stage shrinking to 2 items (4 MiB) must not mutate p1's cache or capacity.
	hAbort := fwkplugin.NewEppHandle(t.Context(), nil)
	poolAbort := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("mm", ProducerType, json.RawMessage(`{"cacheSizeInMBPerServer":4}`), hAbort)
	require.NoError(t, err)
	assert.Equal(t, 4, p1.cacheSize)
	assert.Len(t, p1.cacheSnapshot(), 4)
	poolAbort.Abort()
	assert.Equal(t, 4, p1.cacheSize)
	assert.Len(t, p1.cacheSnapshot(), 4)

	// Gen 2 commits shrink to capacity = 2 items (4 MiB):
	// podA has 1 pinned ("pinned") + 3 freeable ("old-1", "old-2", "old-3") -> evicts "old-1" and "old-2", keeping "pinned" and "old-3".
	h2 := fwkplugin.NewEppHandle(t.Context(), func() []k8stypes.NamespacedName {
		return []k8stypes.NamespacedName{podA, podB}
	})
	pool2 := loader.NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("mm", ProducerType, json.RawMessage(`{"cacheSizeInMBPerServer":4}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{"mm"}, diff2.Reloaded)
	assert.Same(t, gen1["mm"].Core, gen2["mm"].Core)

	p2 := raw2.(*Producer)
	assert.Same(t, p1.encoderCacheCore, p2.encoderCacheCore)
	assert.Equal(t, 2, p2.cacheSize)

	snap := p2.cacheSnapshot()
	assert.NotContains(t, snap["old-1"], podA.String())
	assert.NotContains(t, snap["old-2"], podA.String())
	assert.Contains(t, snap["pinned"], podA.String())
	assert.Contains(t, snap["old-3"], podA.String())

	// Extract on Gen 1 (as wired into datalayer.Runtime) deletes podB on the shared core.
	require.NoError(t, p1.Extract(t.Context(), fwkdl.EndpointEvent{
		Type:     fwkdl.EventDelete,
		Endpoint: fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{ID: podB}, nil),
	}))
	assert.NotContains(t, p2.cacheSnapshot()["old-3"], podB.String())

	// Finishing the Gen 1 request releases "pinned" into freeable so a new Gen 2 request can reclaim it.
	p1.ResponseBody(t.Context(), pinnedReq, &fwkrh.Response{
		StartOfStream:    true,
		EndOfStream:      true,
		TerminationCause: fwkrh.TerminationCauseNatural,
	}, epA.GetMetadata())
	loader.ReleaseManagedPlugins(gen1)

	// Gen 3 changes unit geometry to embeddings -> falls back to Factory with isolated core.
	h3 := fwkplugin.NewEppHandle(t.Context(), nil)
	pool3 := loader.NewStagePool(t.Context(), 3, gen2, metricsMgr.BeginStage())
	raw3, err := pool3.Resolve("mm", ProducerType, json.RawMessage(`{"cacheSizeInEmbeddingsPerServer":256}`), h3)
	require.NoError(t, err)
	gen3, diff3 := pool3.Commit()
	assert.Equal(t, []string{"mm"}, diff3.Reloaded)
	assert.NotSame(t, gen2["mm"].Core, gen3["mm"].Core)

	p3 := raw3.(*Producer)
	assert.NotSame(t, p2.encoderCacheCore, p3.encoderCacheCore)
	assert.Empty(t, p3.cacheSnapshot())

	loader.ReleaseManagedPlugins(gen2)
	loader.ReleaseManagedPlugins(gen3)
}

func TestReloadConcurrentRequestsAndResizeRace(t *testing.T) {
	p1 := newTestProducer(t, &Parameters{CacheSizeInEmbeddingsPerServer: 64}, nil)
	pod := k8stypes.NamespacedName{Namespace: "default", Name: "pod-race"}
	ep := newEndpoint(pod)

	raw2, commit2, err := p1.Reload(fwkplugin.StrictDecoder(json.RawMessage(`{"cacheSizeInEmbeddingsPerServer":16}`)), nil)
	require.NoError(t, err)
	p2 := raw2.(*Producer)

	const workers = 8
	const perWorker = 25
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			target := p1
			if workerID%2 == 1 {
				target = p2
			}
			for i := range perWorker {
				reqID := fmt.Sprintf("req-%d-%d", workerID, i)
				hash := fmt.Sprintf("hash-%d", i%12)
				req := requestWithHashes(reqID, map[string]int{hash: 4})
				localEP := newEndpoint(pod)
				assert.NoError(t, target.Produce(context.Background(), req, []fwksched.Endpoint{localEP}))
				assert.NoError(t, target.PreRequest(context.Background(), req, schedulingResult(localEP)))
				target.ResponseBody(context.Background(), req, &fwkrh.Response{
					StartOfStream:    true,
					EndOfStream:      true,
					TerminationCause: fwkrh.TerminationCauseNatural,
				}, ep.GetMetadata())
			}
		}(w)
	}

	commit2()
	wg.Wait()

	p2.mutex.RLock()
	used := p2.caches[pod.String()].used
	capacity := p2.caches[pod.String()].capacity
	p2.mutex.RUnlock()
	assert.Equal(t, 16, capacity)
	assert.LessOrEqual(t, used, 16)
}
